//go:build !darwin && !linux

package recovery

import "errors"

func publish(from, to string) error {
	return errors.New("exclusive snapshot publication requires Linux or macOS")
}
