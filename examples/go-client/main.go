// Command go-client appends one event and reports the SHA-256 of each event
// this consumer has processed through the append receipt's offset.
package main

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/orivstelq/logmantle/client"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, input io.Reader, output io.Writer) error {
	var cfg client.Config
	flags := flag.NewFlagSet("go-client", flag.ContinueOnError)
	flags.StringVar(&cfg.Address, "target", "", "stream listener IP:port")
	flags.StringVar(&cfg.ClusterID, "cluster", "", "cluster ID")
	flags.Uint64Var(&cfg.VoterID, "node", 0, "intended voter ID")
	flags.StringVar(&cfg.CAFile, "ca", "", "stream CA file")
	flags.StringVar(&cfg.CertFile, "cert", "", "stream client certificate file")
	flags.StringVar(&cfg.KeyFile, "key", "", "stream client key file")
	producer := flags.String("producer", "file-import", "persistent producer ID")
	sequence := flags.Uint64("sequence", 0, "producer sequence, starting at one")
	group := flags.String("group", "sha256-audit", "consumer checkpoint group")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *sequence == 0 {
		return fmt.Errorf("set -sequence to a positive number and pipe one payload into stdin")
	}
	payload, err := io.ReadAll(io.LimitReader(input, client.MaxPayloadBytes+1))
	if err != nil {
		return fmt.Errorf("read event: %w", err)
	}
	if len(payload) > client.MaxPayloadBytes {
		return fmt.Errorf("input exceeds %d bytes", client.MaxPayloadBytes)
	}
	stream, err := client.New(cfg)
	if err != nil {
		return err
	}
	defer stream.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	receipt, err := stream.Append(ctx, *producer, *sequence, payload)
	if err != nil {
		return fmt.Errorf("append producer %q sequence %d: %w", *producer, *sequence, err)
	}
	offset, err := stream.ReadCheckpoint(ctx, *group)
	if err != nil {
		return err
	}
	for offset < receipt.Offset {
		page, err := stream.Fetch(ctx, offset+1, client.FetchOptions{})
		if err != nil {
			return err
		}
		if len(page.Events) == 0 {
			return fmt.Errorf("missing committed offset %d", offset+1)
		}
		for _, event := range page.Events {
			if event.Offset > receipt.Offset {
				break
			}
			if _, err := fmt.Fprintf(output, "%d %x\n", event.Offset, sha256.Sum256(event.Payload)); err != nil {
				return err
			}
			offset = event.Offset
		}
		// The digest output can repeat if the process stops before this
		// checkpoint commits. Its offset is a stable downstream identity.
		if err := stream.CommitCheckpoint(ctx, *group, offset); err != nil {
			return fmt.Errorf("checkpoint at offset %d: %w", offset, err)
		}
	}
	return nil
}
