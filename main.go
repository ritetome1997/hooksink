package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
)

const (
	defaultMaxBytes = 1 << 20
	exitOK          = 0
	exitFailure     = 1
	exitUsage       = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hooksink", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "inbox", "directory that holds the append-only segments")
	maxBytes := fs.Int64("max-bytes", defaultMaxBytes, "rotate once a segment would grow past this size")
	source := fs.String("source", "generic", "label stored with each payload")
	stats := fs.Bool("stats", false, "print segment statistics and exit")
	if err := fs.Parse(args); err != nil {
		return exitUsage
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "hooksink: unexpected argument %q\n", fs.Arg(0))
		return exitUsage
	}
	sink, err := NewSink(*dir, *maxBytes)
	if err != nil {
		fmt.Fprintf(stderr, "hooksink: %v\n", err)
		return exitUsage
	}
	if *stats {
		summary, err := sink.Stats()
		if err != nil {
			fmt.Fprintf(stderr, "hooksink: %v\n", err)
			return exitFailure
		}
		if err := json.NewEncoder(stdout).Encode(summary); err != nil {
			fmt.Fprintf(stderr, "hooksink: %v\n", err)
			return exitFailure
		}
		return exitOK
	}
	payload, err := io.ReadAll(stdin)
	if err != nil {
		fmt.Fprintf(stderr, "hooksink: read stdin: %v\n", err)
		return exitFailure
	}
	result, err := sink.Write(*source, payload)
	if err != nil {
		fmt.Fprintf(stderr, "hooksink: %v\n", err)
		return exitUsage
	}
	if err := json.NewEncoder(stdout).Encode(result); err != nil {
		fmt.Fprintf(stderr, "hooksink: %v\n", err)
		return exitFailure
	}
	return exitOK
}
