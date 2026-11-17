package cli

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// ErrNotConfirmed means the operator answered no. Nothing was changed.
var ErrNotConfirmed = errors.New("not confirmed; nothing was changed")

// Confirmer asks the operator before a command discards data or bypasses a
// safety check. It never assumes consent: without a terminal to ask on, it
// fails and names the flag that gives consent explicitly.
type Confirmer struct {
	In  io.Reader
	Out io.Writer
	// Interactive is whether In is a terminal an operator is typing at.
	Interactive bool
}

// Confirm shows prompt and asks for "yes". flag is the command-line flag
// that confirms non-interactively.
func (c Confirmer) Confirm(prompt, flag string) error {
	if !c.Interactive {
		return fmt.Errorf("%s\n\nrefusing to continue: this needs confirmation, stdin is not a terminal, "+
			"and %s was not given; nothing was changed", prompt, flag)
	}
	if _, err := fmt.Fprintf(c.Out, "%s\n\nType \"yes\" to continue: ", prompt); err != nil {
		return err
	}
	line, err := bufio.NewReader(c.In).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "yes", "y":
		return nil
	}
	return ErrNotConfirmed
}

// isTerminal reports whether r is a character device, such as a terminal.
func isTerminal(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// ExitError ends the program with Code. When Err is nil nothing more is
// printed: the command has already said what it needed to.
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("exit status %d", e.Code)
	}
	return e.Err.Error()
}

func (e *ExitError) Unwrap() error { return e.Err }
