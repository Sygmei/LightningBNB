package bluetooth

import (
	"errors"
	"testing"

	"github.com/saltosystems/winrt-go/windows/devices/bluetooth/genericattributeprofile"
	"github.com/saltosystems/winrt-go/windows/foundation"
)

// The native objects are nil here, so any call that reaches them crashes, much
// like a call to an object that Disconnect has already released.
func TestClosedDeviceDoesNotTouchNativeObjects(t *testing.T) {
	device := Device{state: &deviceState{closed: true}}
	characteristic := DeviceCharacteristic{&deviceCharacteristic{
		service:    DeviceService{&deviceService{device: device}},
		properties: genericattributeprofile.GattCharacteristicPropertiesNotify,
	}}
	callback := func([]byte) {}
	characteristic.callback.Store(&callback)

	if err := device.Disconnect(); err != nil {
		t.Errorf("repeated Disconnect: %v", err)
	}
	if connected, err := device.Connected(); connected || err != nil {
		t.Errorf("Connected = %t, %v", connected, err)
	}
	if _, err := device.DiscoverServices(nil); !errors.Is(err, errDeviceClosed) {
		t.Errorf("DiscoverServices error = %v", err)
	}
	if _, err := characteristic.GetMTU(); !errors.Is(err, errDeviceClosed) {
		t.Errorf("GetMTU error = %v", err)
	}
	if err := characteristic.EnableNotifications(nil); err != nil {
		t.Errorf("disable notifications: %v", err)
	}
	if characteristic.callback.Load() != nil {
		t.Error("callback is still installed")
	}
	if err := (Device{}).Disconnect(); err != nil {
		t.Errorf("Disconnect of an empty device: %v", err)
	}
}

func TestAwaitRejectsOperationThatDidNotStart(t *testing.T) {
	var operation *foundation.IAsyncOperation
	if err := awaitAsyncOperation(operation, ""); err == nil {
		t.Fatal("missing operation was accepted")
	}
}
