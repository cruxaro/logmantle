package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type clientFlags struct {
	target, cluster string
	node            uint64
	tls             config.TLSFiles
	timeout         time.Duration
}

func bindClientFlags(cmd *cobra.Command) *clientFlags {
	f := &clientFlags{}
	set := cmd.PersistentFlags()
	set.StringVar(&f.target, "target", "", "stream IP:port")
	set.StringVar(&f.cluster, "cluster", "", "cluster identifier")
	set.Uint64Var(&f.node, "node", 0, "expected server voter ID")
	set.StringVar(&f.tls.CA, "ca", "", "stream authority bundle")
	set.StringVar(&f.tls.Cert, "cert", "", "stream client certificate")
	set.StringVar(&f.tls.Key, "key", "", "stream client private key")
	set.DurationVar(&f.timeout, "timeout", 3*time.Second, "operation deadline (maximum 5s)")
	return f
}

type clientAction func(context.Context, *streamclient.Client) (proto.Message, error)

func (f *clientFlags) run(cmd *cobra.Command, mutation bool, action clientAction) error {
	ctx, cancel, err := streamclient.Deadline(cmd.Context(), f.timeout)
	if err != nil {
		return err
	}
	defer cancel()
	client, err := streamclient.Dial(f.target, f.cluster, f.node, f.tls)
	if err != nil {
		return err
	}
	defer client.Close()
	reply, err := action(ctx, client)
	if err != nil {
		return streamclient.Outcome(err, mutation)
	}
	data, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(reply)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), string(data))
	return err
}

func appendCommandCLI() *cobra.Command {
	cmd := &cobra.Command{Use: "append <producer> <sequence> <file|->", Short: "Append a binary event", Args: cobra.ExactArgs(3)}
	flags := bindClientFlags(cmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		sequence, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil || sequence == 0 {
			return consensus.ErrInvalid
		}
		input := cmd.InOrStdin()
		if args[2] != "-" {
			f, err := os.Open(args[2])
			if err != nil {
				return err
			}
			defer f.Close()
			input = f
		}
		payload, err := io.ReadAll(io.LimitReader(input, consensus.MaxStreamPayload+1))
		if err != nil {
			return err
		}
		if len(payload) > consensus.MaxStreamPayload {
			return fmt.Errorf("event exceeds %d bytes", consensus.MaxStreamPayload)
		}
		return flags.run(cmd, true, func(ctx context.Context, client *streamclient.Client) (proto.Message, error) {
			return client.Append(ctx, &wire.AppendRequest{Producer: args[0], Sequence: sequence, Payload: payload})
		})
	}
	return cmd
}

func fetchCommandCLI() *cobra.Command {
	cmd := &cobra.Command{Use: "fetch <offset>", Short: "Fetch an ordered page of committed events", Args: cobra.ExactArgs(1)}
	flags := bindClientFlags(cmd)
	var records, bytes uint32
	cmd.Flags().Uint32Var(&records, "max-records", 64, "maximum events in the page")
	cmd.Flags().Uint32Var(&bytes, "max-bytes", consensus.MaxFetchBytes, "maximum encoded response bytes")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		offset, err := strconv.ParseUint(args[0], 10, 64)
		if err != nil || offset == 0 {
			return consensus.ErrInvalid
		}
		return flags.run(cmd, false, func(ctx context.Context, client *streamclient.Client) (proto.Message, error) {
			return client.Fetch(ctx, &wire.FetchRequest{Offset: offset, MaxRecords: records, MaxBytes: bytes})
		})
	}
	return cmd
}

func checkpointCommandCLI() *cobra.Command {
	root := &cobra.Command{Use: "checkpoint", Short: "Read and commit consumer progress"}
	flags := bindClientFlags(root)
	root.AddCommand(&cobra.Command{
		Use: "commit <group> <offset>", Short: "Commit the last processed offset", Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			offset, err := strconv.ParseUint(args[1], 10, 64)
			if err != nil {
				return consensus.ErrInvalid
			}
			return flags.run(cmd, true, func(ctx context.Context, client *streamclient.Client) (proto.Message, error) {
				return client.CommitCheckpoint(ctx, &wire.CommitCheckpointRequest{Group: args[0], Offset: offset})
			})
		},
	}, &cobra.Command{
		Use: "read <group>", Short: "Read the last processed offset", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return flags.run(cmd, false, func(ctx context.Context, client *streamclient.Client) (proto.Message, error) {
				return client.ReadCheckpoint(ctx, &wire.ReadCheckpointRequest{Group: args[0]})
			})
		},
	})
	return root
}
