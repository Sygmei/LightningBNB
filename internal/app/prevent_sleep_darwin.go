//go:build darwin

package app

/*
#cgo LDFLAGS: -framework IOKit -framework CoreFoundation
#include <stdlib.h>
#include <CoreFoundation/CoreFoundation.h>
#include <IOKit/pwr_mgt/IOPMLib.h>

static IOReturn lbnbCreateIdleSleepAssertion(const char *reason, IOPMAssertionID *id) {
	CFStringRef name = CFStringCreateWithCString(kCFAllocatorDefault, reason, kCFStringEncodingUTF8);
	if (name == NULL) {
		return kIOReturnNoMemory;
	}
	IOReturn result = IOPMAssertionCreateWithName(
		kIOPMAssertionTypePreventUserIdleSystemSleep,
		kIOPMAssertionLevelOn,
		name,
		id);
	CFRelease(name);
	return result;
}
*/
import "C"

import (
	"context"
	"fmt"
	"io"
	"sync"
	"unsafe"
)

// darwinSleepInhibitor holds an IOKit power assertion that blocks idle system
// sleep while still allowing the display to sleep. User-initiated sleep and
// closing the lid (without clamshell conditions) can still suspend the Mac.
type darwinSleepInhibitor struct {
	id        C.IOPMAssertionID
	closeOnce sync.Once
	closeErr  error
}

func acquireSleepInhibitor(ctx context.Context, reason string) (io.Closer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cReason := C.CString(reason)
	defer C.free(unsafe.Pointer(cReason))

	inhibitor := &darwinSleepInhibitor{}
	if result := C.lbnbCreateIdleSleepAssertion(cReason, &inhibitor.id); result != C.kIOReturnSuccess {
		return nil, fmt.Errorf("create IOKit power assertion: IOReturn 0x%08x", uint32(result))
	}
	return inhibitor, nil
}

func (inhibitor *darwinSleepInhibitor) Close() error {
	inhibitor.closeOnce.Do(func() {
		if result := C.IOPMAssertionRelease(inhibitor.id); result != C.kIOReturnSuccess {
			inhibitor.closeErr = fmt.Errorf("release IOKit power assertion: IOReturn 0x%08x", uint32(result))
		}
	})
	return inhibitor.closeErr
}
