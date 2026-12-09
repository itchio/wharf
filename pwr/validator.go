package pwr

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/itchio/lake"
	"github.com/itchio/lake/tlc"
	"github.com/itchio/screw"

	"github.com/itchio/headway/counter"
	"github.com/itchio/headway/state"
	"github.com/itchio/lake/pools"
	"github.com/itchio/lake/pools/nullpool"
	"github.com/pkg/errors"
)

// MaxWoundSize is how large AggregateWounds will let an aggregate
// wound get before passing it along to its consumer. The idea is, when
// we're verifying a large file, we can start healing it before it's done
// verifying. In practice, this would require sharing file descriptors,
// and so it isn't done yet.
const MaxWoundSize int64 = 4 * 1024 * 1024 // 4MB

// ValidatorContext holds both input and output parameters to the validation
// process (checking that a container corresponds to its signature: that all
// directories exist, symlinks exist and point to the right destinations, files
// exist and have the right content)
type ValidatorContext struct {
	WoundsPath string
	// HealArchive, when set, heals wounds from the archive it opens.
	// It is only called if there are wounds.
	HealArchive ArchiveOpener

	Consumer *state.Consumer

	// FailFast makes Validate return Wounds as errors and stop checking
	FailFast bool

	// Result

	// internal
	Wounds         chan *Wound
	WoundsConsumer WoundsConsumer

	CaseFixStats *lake.CaseFixStats
}

// Validate checks the directory at target using the container info and hashes
// contained in signature. FailFast mode returns an error on the first corruption
// seen, other modes write wounds to a file or for a wounds consumer, like a healer.
func (vctx *ValidatorContext) Validate(ctx context.Context, target string, signature *SignatureInfo) error {
	if vctx.Consumer == nil {
		vctx.Consumer = &state.Consumer{}
	}

	vctx.Wounds = make(chan *Wound, 1024)
	workerErrs := make(chan error, 1)
	consumerErrs := make(chan error, 1)
	cancelled := make(chan struct{})

	var woundsStateConsumer *state.Consumer
	var healerProgress float64
	var bytesDone int64
	var progressMutex sync.Mutex

	updateProgress := func() {
		progressMutex.Lock()
		if woundsStateConsumer == nil {
			scanProgress := float64(bytesDone) / float64(signature.Container.Size)
			vctx.Consumer.Progress(scanProgress)
		} else {
			vctx.Consumer.Progress(healerProgress)
		}
		progressMutex.Unlock()
	}

	onProgress := func(delta int64) {
		progressMutex.Lock()
		bytesDone += delta
		progressMutex.Unlock()
		updateProgress()
	}

	if vctx.WoundsPath != "" && vctx.HealArchive != nil {
		return fmt.Errorf("ValidatorContext: WoundsPath and HealArchive cannot both be set")
	}

	if vctx.FailFast {
		if vctx.WoundsPath != "" {
			return fmt.Errorf("ValidatorContext: FailFast is not compatible with WoundsPath")
		}
		if vctx.HealArchive != nil {
			return fmt.Errorf("ValidatorContext: FailFast is not compatible with HealArchive")
		}

		vctx.WoundsConsumer = &WoundsGuardian{}
	} else if vctx.WoundsPath != "" {
		vctx.WoundsConsumer = &WoundsWriter{
			WoundsPath: vctx.WoundsPath,
		}
	} else if vctx.HealArchive != nil {
		// healers can deal with "everything missing"
		err := os.MkdirAll(target, 0o755)
		if err != nil {
			return err
		}

		// if we have a healer, we may want to fix case first
		if screw.IsCaseInsensitiveFS() {
			targetPool, err := pools.New(ctx, signature.Container, target)
			if err != nil {
				return err
			}
			if cfp, ok := targetPool.(lake.CaseFixerPool); ok {
				vctx.CaseFixStats = &lake.CaseFixStats{}
				err := cfp.FixExistingCase(lake.CaseFixParams{
					Consumer: vctx.Consumer,
					Stats:    vctx.CaseFixStats,
				})
				if err != nil {
					return err
				}
			}
		}

		healer := &ArchiveHealer{
			Open:   vctx.HealArchive,
			Target: target,
		}

		woundsStateConsumer = &state.Consumer{
			OnProgress: func(progress float64) {
				progressMutex.Lock()
				healerProgress = progress
				progressMutex.Unlock()
				updateProgress()
			},
			OnProgressLabel: func(label string) {
				vctx.Consumer.ProgressLabel(label)
			},
			OnMessage: func(lvl string, msg string) {
				if vctx.Consumer.OnProgressLabel != nil {
					vctx.Consumer.OnMessage(lvl, msg)
				}
			},
		}
		healer.SetConsumer(woundsStateConsumer)

		vctx.WoundsConsumer = healer
	} else {
		vctx.WoundsConsumer = &WoundsPrinter{
			Consumer: vctx.Consumer,
		}
	}

	go func() {
		consumerErrs <- vctx.WoundsConsumer.Do(ctx, signature.Container, vctx.Wounds)

		// throw away wounds until closed
		for range vctx.Wounds {
			// muffin
		}
	}()

	// validate dirs and symlinks first
	for dirIndex, dir := range signature.Container.Dirs {
		path := filepath.Join(target, filepath.FromSlash(dir.Path))
		stats, err := os.Lstat(path)
		if err != nil {
			if IsNotExist(err) {
				vctx.Wounds <- &Wound{
					Kind:  WoundKind_DIR,
					Index: int64(dirIndex),
				}
				continue
			} else {
				return err
			}
		}

		if !stats.IsDir() {
			vctx.Wounds <- &Wound{
				Kind:  WoundKind_DIR,
				Index: int64(dirIndex),
			}
			continue
		}
	}

	for symlinkIndex, symlink := range signature.Container.Symlinks {
		path := filepath.Join(target, filepath.FromSlash(symlink.Path))

		doWholeSymlinkWound := func() {
			wound := &Wound{
				Kind:  WoundKind_SYMLINK,
				Index: int64(symlinkIndex),
			}

			select {
			case vctx.Wounds <- wound:
			case <-cancelled:
			}
		}

		stats, err := os.Lstat(path)
		if err == nil {
			// did stat!
			if stats.IsDir() {
				vctx.Consumer.Debugf("(%s) expected symlink, found dir", path)
				doWholeSymlinkWound()
				continue
			}

			if stats.Mode()&os.ModeSymlink == 0 {
				vctx.Consumer.Debugf("(%s) expected symlink, found.. not a symlink (regular file probably)", path)
				doWholeSymlinkWound()
				continue
			}
		}

		dest, err := os.Readlink(path)
		if err != nil {
			if os.IsNotExist(err) {
				vctx.Consumer.Debugf("(%s) expected symlink, was missing", path)
				doWholeSymlinkWound()
				continue
			} else {
				return errors.WithStack(err)
			}
		}

		if dest != filepath.FromSlash(symlink.Dest) {
			vctx.Consumer.Debugf("(%s) expected symlink to (%s), found symlink to (%s)", path, filepath.FromSlash(symlink.Dest), dest)
			vctx.Wounds <- &Wound{
				Kind:  WoundKind_SYMLINK,
				Index: int64(symlinkIndex),
			}
			continue
		}
	}

	fileIndices := make(chan int64)

	go vctx.validate(ctx, target, signature, fileIndices, workerErrs, onProgress, cancelled)

	var retErr error
	sending := true

	for fileIndex := range signature.Container.Files {
		if !sending {
			break
		}

		select {
		case workerErr := <-workerErrs:
			workerErrs <- nil
			retErr = workerErr
			close(cancelled)
			sending = false

		case consumerErr := <-consumerErrs:
			consumerErrs <- nil
			retErr = consumerErr
			close(cancelled)
			sending = false

		case fileIndices <- int64(fileIndex):
			// just queued another file
		}
	}

	close(fileIndices)

	// wait for all workers to finish
	err := <-workerErrs
	if err != nil {
		if retErr == nil {
			retErr = err
		}
	}

	close(vctx.Wounds)

	// wait for wound consumer to finish
	cErr := <-consumerErrs
	if cErr != nil {
		if retErr == nil {
			retErr = cErr
		}
	}

	return retErr
}

type onProgressFunc func(delta int64)

func (vctx *ValidatorContext) validate(ctx context.Context, target string, signature *SignatureInfo, fileIndices chan int64,
	errs chan error, onProgress onProgressFunc, cancelled chan struct{}) {

	var retErr error

	targetPool, err := pools.New(ctx, signature.Container, target)
	if err != nil {
		errs <- err
		return
	}

	defer func() {
		err := targetPool.Close()
		if err != nil {
			retErr = errors.WithStack(err)
			return
		}

		errs <- retErr
	}()

	validatingPool := &ValidatingPool{
		Pool:      nullpool.New(signature.Container),
		Container: signature.Container,
		Signature: signature,

		Wounds: vctx.Wounds,
		WoundsFilter: func(wounds chan *Wound) chan *Wound {
			return AggregateWounds(wounds, MaxWoundSize)
		},
	}

	doOne := func(fileIndex int64) error {
		file := signature.Container.Files[fileIndex]

		doWholeFileWound := func() {
			wound := &Wound{
				Kind:  WoundKind_FILE,
				Index: fileIndex,
				Start: 0,
				End:   file.Size,
			}
			onProgress(file.Size)

			select {
			case vctx.Wounds <- wound:
			case <-cancelled:
			}
		}

		path := filepath.Join(target, filepath.FromSlash(file.Path))
		stats, err := os.Lstat(path)
		if err == nil {
			// did stat
			if stats.IsDir() {
				vctx.Consumer.Debugf("(%s) expected file but found dir", file.Path)
				doWholeFileWound()
				return nil
			}

			if stats.Mode()&os.ModeSymlink != 0 {
				vctx.Consumer.Debugf("(%s) expected file but found symlink", file.Path)
				doWholeFileWound()
				return nil
			}
		}

		var reader io.Reader
		reader, err = targetPool.GetReader(fileIndex)
		if err != nil {
			vctx.Consumer.Debugf("(%s) expected file, got error %+v", file.Path, err)

			// whole file is missing
			doWholeFileWound()
			return nil
		}

		var writer io.WriteCloser
		writer, err = validatingPool.GetWriter(fileIndex)
		if err != nil {
			return err
		}

		defer writer.Close()

		lastCount := int64(0)
		countingWriter := counter.NewWriterCallback(func(count int64) {
			delta := count - lastCount
			onProgress(delta)
			lastCount = count
		}, writer)

		var writtenBytes int64
		writtenBytes, err = io.Copy(countingWriter, reader)
		if err != nil {
			return err
		}

		if writtenBytes != file.Size {
			onProgress(file.Size - writtenBytes)
			wound := &Wound{
				Kind:  WoundKind_FILE,
				Index: fileIndex,
				Start: writtenBytes,
				End:   file.Size,
			}

			select {
			case vctx.Wounds <- wound:
			case <-cancelled:
			}
		}

		return nil
	}

	for {
		select {
		case fileIndex, ok := <-fileIndices:
			if !ok {
				// no more work
				return
			}

			err := doOne(fileIndex)
			if err != nil {
				if retErr == nil {
					retErr = err
				}
				return
			}
		case <-cancelled:
			// cancelled
			return
		}
	}
}

// AssertValid validates target in FailFast mode - it's a shorthand
// so that setting up ValidatorContext isn't needed
func AssertValid(ctx context.Context, target string, signature *SignatureInfo) error {
	vctx := &ValidatorContext{
		FailFast: true,
		Consumer: &state.Consumer{},
	}

	err := vctx.Validate(ctx, target, signature)
	if err != nil {
		return err
	}

	return nil
}

func AssertNoGhosts(ctx context.Context, target string, signature *SignatureInfo) error {
	refContainer := signature.Container
	gotContainer, err := tlc.WalkAny(ctx, target, tlc.WalkOpts{})
	if err != nil {
		return err
	}

	return refContainer.EnsureEqual(gotContainer)
}

// IsNotExist is a variant of os.IsNotExist that works with nested errors
func IsNotExist(err error) bool {
	return os.IsNotExist(errors.Cause(err))
}
