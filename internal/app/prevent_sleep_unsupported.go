//go:build !linux && !windows && !darwin

package app

import (
	"context"
	"errors"
	"io"
)

func acquireSleepInhibitor(context.Context, string) (io.Closer, error) {
	return nil, errors.New("sleep prevention is unsupported on this platform")
}
