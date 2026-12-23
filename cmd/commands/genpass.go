package commands

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"go.gmountie.dev/gmountie/pkg/common/passhash"

	"github.com/spf13/cobra"
)

var genpassCmd = &cobra.Command{
	Use:   "genpass",
	Short: "Generate an argon2id password hash for use in basic-auth config",
	Long: "Reads a password from stdin (or terminal — no echo), confirms it,\n" +
		"and prints the argon2id PHC string on stdout. Paste the output into\n" +
		"the server config under auth.users[].password_hash.",
	RunE: runGenpass,
}

func init() {
	rootCmd.AddCommand(genpassCmd)
}

func runGenpass(cmd *cobra.Command, _ []string) error {
	phc, err := readNewPasswordHash(cmd)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintln(cmd.OutOrStdout(), phc)
	return nil
}

// minGoodPassword is the length below which a new password gets a warning.
const minGoodPassword = 12

// readNewPasswordHash asks for a new password twice and returns its hash.
func readNewPasswordHash(cmd *cobra.Command) (string, error) {
	read := makePasswordReader(cmd.InOrStdin(), cmd.ErrOrStderr())
	pw1, err := read("Password: ")
	if err != nil {
		return "", err
	}
	if pw1 == "" {
		return "", errors.New("password required")
	}
	pw2, err := read("Confirm:  ")
	if err != nil {
		return "", err
	}
	if pw1 != pw2 {
		return "", errors.New("passwords do not match")
	}
	if utf8.RuneCountInString(pw1) < minGoodPassword {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: this password is short. The server slows down guessing but does not "+
			"block it: use %d characters or more if others can reach the port\n", minGoodPassword)
	}
	phc, err := passhash.Hash(pw1)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return phc, nil
}
