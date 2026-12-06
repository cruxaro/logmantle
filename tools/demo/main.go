package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

func run(ctx context.Context, args []string) (err error) {
	flags := flag.NewFlagSet("logmantle-demo", flag.ContinueOnError)
	state := flags.String("state", ".logmantle-demo", "private demonstration state directory")
	subnet := flags.String("subnet", "172.30.247.0/24", "unused private network used at credential creation")
	port := flags.Int("base-port", 17850, "loopback ports start at base + 1")
	confirm := flags.Bool("confirm", false, "confirm removal of this demonstration's volumes")
	if err := flags.Parse(args); err != nil {
		return err
	}
	pos := flags.Args()
	if len(pos) < 1 || len(pos) > 2 {
		return errors.New("use credentials, initialize, up, leader, restart VOTER, down, reset or verify")
	}
	if len(pos) == 2 && pos[0] != "restart" {
		return errors.New("only restart accepts a voter argument")
	}
	dir, err := filepath.Abs(*state)
	if err != nil {
		return err
	}

	if pos[0] == "credentials" || pos[0] == "verify" {
		p, err := provision(dir, *subnet, *port)
		if err != nil {
			return err
		}
		fmt.Printf("Generated seven-day demonstration credentials in %s for %s\n", dir, p.Name)
		if pos[0] == "credentials" {
			return nil
		}
		if err := localEngine(ctx); err != nil {
			return err
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			err = errors.Join(err, p.down(cleanup, true))
		}()
		if err := p.initialize(ctx); err != nil {
			return err
		}
		if err := p.up(ctx); err != nil {
			return err
		}
		return p.verify(ctx)
	}
	p, err := loadProject(dir)
	if err != nil {
		return err
	}
	if err := localEngine(ctx); err != nil {
		return err
	}
	if err := p.verifyOwnership(ctx); err != nil {
		return err
	}
	switch pos[0] {
	case "initialize":
		return p.initialize(ctx)
	case "up":
		return p.up(ctx)
	case "leader":
		id, err := p.waitLeader(ctx, 0)
		if err == nil {
			fmt.Printf("Leader voter %d at %s\n", id, p.endpoint(id))
		}
		return err
	case "restart":
		if len(pos) != 2 {
			return errors.New("restart requires a voter ID")
		}
		id, err := strconv.ParseUint(pos[1], 10, 64)
		if err != nil || id < 1 || id > 3 {
			return errors.New("voter ID must be 1, 2 or 3")
		}
		if _, err := p.compose(ctx, "stop", "--timeout", "6", voter(id)); err != nil {
			return err
		}
		return p.up(ctx, voter(id))
	case "down":
		return p.down(ctx, false)
	case "reset":
		if !*confirm {
			return errors.New("reset destroys this project's volumes. Pass -confirm before reset")
		}
		return p.down(ctx, true)
	default:
		return fmt.Errorf("unknown demonstration command %q", pos[0])
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
