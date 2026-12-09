package pwr

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itchio/arkive/zip"
	"github.com/itchio/headway/state"
	"github.com/itchio/httpkit/eos"
	"github.com/itchio/lake/pools"
	"github.com/itchio/lake/tlc"
	"github.com/itchio/randsource"
	"github.com/itchio/wharf/wtest"
	"github.com/stretchr/testify/assert"
)

func Test_NewHealer(t *testing.T) {
	_, err := NewHealer("", "/dev/null")
	assert.Error(t, err)

	_, err = NewHealer("nope,/dev/null", "invalid")
	assert.Error(t, err)

	healer, err := NewHealer("archive,/dev/null", "invalid")
	assert.NoError(t, err)

	_, ok := healer.(*ArchiveHealer)
	assert.True(t, ok)
}

type healMethod func()

func Test_ArchiveHealer(t *testing.T) {
	mainDir, err := os.MkdirTemp("", "archivehealer")
	assert.NoError(t, err)
	defer os.RemoveAll(mainDir)

	archivePath := filepath.Join(mainDir, "archive.zip")
	archiveWriter, err := os.Create(archivePath)
	assert.NoError(t, err)
	defer archiveWriter.Close()

	targetDir := filepath.Join(mainDir, "target")
	assert.NoError(t, os.MkdirAll(targetDir, 0755))

	zw := zip.NewWriter(archiveWriter)
	numFiles := 16

	prng := randsource.Reader{
		Source: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	fakeData, err := io.ReadAll(io.LimitReader(prng, 4*1024))
	wtest.Must(t, err)

	nameFor := func(index int) string {
		return fmt.Sprintf("file-%d", index)
	}

	pathFor := func(index int) string {
		return filepath.Join(targetDir, nameFor(index))
	}

	for i := range numFiles {
		fh := &zip.FileHeader{
			Name: nameFor(i),
		}
		fh.Method = zip.Deflate

		writer, cErr := zw.CreateHeader(fh)
		assert.NoError(t, cErr)

		_, cErr = writer.Write(fakeData)
		assert.NoError(t, cErr)
	}

	assert.NoError(t, zw.Close())

	container, err := tlc.WalkAny(context.Background(), archivePath, tlc.WalkOpts{})
	assert.NoError(t, err)

	pool, err := pools.New(context.Background(), container, archivePath)
	wtest.Must(t, err)

	consumer := &state.Consumer{}

	hashes, err := ComputeSignature(context.Background(), container, pool, consumer)
	wtest.Must(t, err)

	sigInfo := &SignatureInfo{
		Container: container,
		Hashes:    hashes,
	}

	healDirect := func() {
		// the archive is opened once for all the wounded files, with the
		// healer's consumer
		healerConsumer := &state.Consumer{}
		opens := 0
		healer := &ArchiveHealer{
			Target: targetDir,
			Open: func(ctx context.Context, c *state.Consumer) (eos.File, error) {
				opens++
				assert.Same(t, healerConsumer, c)
				return OpenArchivePath(archivePath)(ctx, c)
			},
		}
		healer.SetConsumer(healerConsumer)
		defer func() { assert.Equal(t, 1, opens) }()

		wounds := make(chan *Wound)
		done := make(chan bool)

		go func() {
			err := healer.Do(context.Background(), container, wounds)
			assert.NoError(t, err)
			done <- true
		}()

		for i := range numFiles {
			wounds <- &Wound{
				Kind:  WoundKind_FILE,
				Index: int64(i),
				Start: 0,
				End:   int64(len(fakeData)),
			}
		}

		close(wounds)

		<-done
	}

	healValidate := func() {
		vc := &ValidatorContext{
			Consumer:    consumer,
			HealArchive: OpenArchivePath(archivePath),
		}
		wtest.Must(t, vc.Validate(context.Background(), targetDir, sigInfo))
	}

	var healMethods = map[string]healMethod{
		"direct":   healDirect,
		"validate": healValidate,
	}

	assertAllFilesHealed := func() {
		for i := range numFiles {
			data, err := os.ReadFile(pathFor(i))
			assert.NoError(t, err)

			assert.Equal(t, fakeData, data)
		}
	}

	for healMethod, doHeal := range healMethods {
		wtest.Must(t, os.RemoveAll(targetDir))

		t.Logf("...with no files present (%s)", healMethod)
		doHeal()
		assertAllFilesHealed()

		t.Logf("...with one file too long (%s)", healMethod)
		assert.NoError(t, os.WriteFile(pathFor(3), bytes.Repeat(fakeData, 4), 0644))
		doHeal()
		assertAllFilesHealed()

		t.Logf("...with one file too short (%s)", healMethod)
		assert.NoError(t, os.WriteFile(pathFor(7), fakeData[:1], 0644))
		doHeal()
		assertAllFilesHealed()

		t.Logf("...with one file slightly corrupted (%s)", healMethod)
		corruptedFakeData := append([]byte{}, fakeData...)
		corruptedFakeData[2] = 255
		assert.NoError(t, os.WriteFile(pathFor(9), corruptedFakeData, 0644))
		doHeal()
		assertAllFilesHealed()
	}
}

func Test_ArchiveHealerOpensOnlyForFileWounds(t *testing.T) {
	target := t.TempDir()
	container := &tlc.Container{
		Dirs: []*tlc.Dir{{Path: "some-dir", Mode: 0o755}},
	}

	for _, tc := range []struct {
		name   string
		wounds []*Wound
	}{
		{"no wounds", nil},
		{"dir wounds only", []*Wound{{Kind: WoundKind_DIR, Index: 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opens := 0
			healer := &ArchiveHealer{
				Target: target,
				Open: func(ctx context.Context, consumer *state.Consumer) (eos.File, error) {
					opens++
					return nil, fmt.Errorf("should not be needed")
				},
			}

			wounds := make(chan *Wound, len(tc.wounds))
			for _, w := range tc.wounds {
				wounds <- w
			}
			close(wounds)
			err := healer.Do(context.Background(), container, wounds)
			assert.NoError(t, err)
			assert.Equal(t, 0, opens)
		})
	}
}

func Test_ArchiveHealerOpenReturningNothing(t *testing.T) {
	healer := &ArchiveHealer{
		Open: func(ctx context.Context, consumer *state.Consumer) (eos.File, error) {
			return nil, nil
		},
	}
	_, err := healer.openArchive(context.Background())
	assert.ErrorContains(t, err, "no file")
}

func Test_ValidatorFailFastRejectsHealArchive(t *testing.T) {
	vc := &ValidatorContext{
		FailFast:    true,
		HealArchive: OpenArchivePath("/dev/null"),
	}
	err := vc.Validate(context.Background(), t.TempDir(), &SignatureInfo{Container: &tlc.Container{}})
	assert.ErrorContains(t, err, "not compatible with HealArchive")
}

func Test_ValidatorRejectsWoundsPathWithHealArchive(t *testing.T) {
	vc := &ValidatorContext{
		WoundsPath:  filepath.Join(t.TempDir(), "wounds"),
		HealArchive: OpenArchivePath("/dev/null"),
	}
	err := vc.Validate(context.Background(), t.TempDir(), &SignatureInfo{Container: &tlc.Container{}})
	assert.ErrorContains(t, err, "cannot both be set")
}

type closeCountingFile struct {
	eos.File
	closes atomic.Int32
}

func (f *closeCountingFile) Close() error {
	f.closes.Add(1)
	return f.File.Close()
}

// An early return from Do must not leave the heal goroutine running: the
// archive it is opening (or reading) has to be closed, exactly once, by
// the time Do returns.
func Test_ArchiveHealerEarlyReturnClosesArchive(t *testing.T) {
	notAZip, err := os.Open(os.Args[0])
	assert.NoError(t, err)
	archive := &closeCountingFile{File: notAZip}

	opening := make(chan struct{})
	healer := &ArchiveHealer{
		Target:   t.TempDir(),
		Consumer: &state.Consumer{},
		Open: func(ctx context.Context, consumer *state.Consumer) (eos.File, error) {
			close(opening)
			// finishes only once Do is giving up
			<-ctx.Done()
			return archive, nil
		},
	}
	container := &tlc.Container{
		Files: []*tlc.File{{Path: "a", Mode: 0o644, Size: 10}},
	}

	wounds := make(chan *Wound)
	done := make(chan error, 1)
	go func() {
		done <- healer.Do(context.Background(), container, wounds)
	}()

	wounds <- &Wound{Kind: WoundKind_FILE, Index: 0, Start: 0, End: 10}
	<-opening
	// an unknown kind makes Do return while the archive is still opening
	wounds <- &Wound{Kind: WoundKind(99)}

	assert.ErrorContains(t, <-done, "Unknown wound kind")
	assert.EqualValues(t, 1, archive.closes.Load())
}

// A cancelled heal must not look like a finished one, or Do can report
// success for files it never healed.
func Test_ArchiveHealerHealReportsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	healer := &ArchiveHealer{Consumer: &state.Consumer{}}
	err := healer.heal(ctx, &tlc.Container{}, nil, make(chan int64), func(int64) {})
	assert.ErrorIs(t, err, context.Canceled)
}
