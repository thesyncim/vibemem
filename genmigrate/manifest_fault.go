package genmigrate

import (
	"os"
	"sync"

	"github.com/thesyncim/vibekit/pageio"
)

// ManifestFaultMode names how a programmed migration manifest write fails.
type ManifestFaultMode uint8

const (
	// ManifestFaultNone disables fault injection.
	ManifestFaultNone ManifestFaultMode = iota
	// ManifestFaultLost writes nothing and fails: the write never reached stable storage.
	ManifestFaultLost
	// ManifestFaultTorn writes the first half of the image, syncs it, and fails.
	ManifestFaultTorn
	// ManifestFaultLanded writes and syncs the whole image and still fails.
	ManifestFaultLanded
)

// ManifestFaultPlan fails the Write-th (zero-based) manifest write to File.
type ManifestFaultPlan struct {
	File  *os.File
	Write int
	Mode  ManifestFaultMode
}

var manifestFaults struct {
	sync.Mutex
	plan   ManifestFaultPlan
	writes int
	fired  bool
}

// ProgramManifestFault installs plan for crash-matrix tests and resets the
// write count. A zero plan disables injection.
func ProgramManifestFault(plan ManifestFaultPlan) {
	f := &manifestFaults
	f.Lock()
	f.plan, f.writes, f.fired = plan, 0, false
	f.Unlock()
}

// ManifestFaultState reports how many manifest writes to the programmed file
// were seen and whether the programmed fault fired.
func ManifestFaultState() (writes int, fired bool) {
	f := &manifestFaults
	f.Lock()
	defer f.Unlock()
	return f.writes, f.fired
}

func manifestFaultAt(file *os.File) ManifestFaultMode {
	f := &manifestFaults
	f.Lock()
	defer f.Unlock()
	if f.plan.File == nil || f.plan.File != file {
		return ManifestFaultNone
	}
	ordinal := f.writes
	f.writes++
	if f.plan.Mode == ManifestFaultNone || ordinal != f.plan.Write {
		return ManifestFaultNone
	}
	f.fired = true
	return f.plan.Mode
}

func (s *ManifestStore) fault(mode ManifestFaultMode, image []byte, at int64) error {
	switch mode {
	case ManifestFaultTorn:
		if _, err := s.file.WriteAt(image[:len(image)/2], at); err != nil {
			return err
		}
		_ = pageio.DataSync(s.file)
	case ManifestFaultLanded:
		if _, err := s.file.WriteAt(image, at); err != nil {
			return err
		}
		_ = pageio.DataSync(s.file)
	}
	return ErrFaultInjected
}
