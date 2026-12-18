# Distributed Systems Labs

## MIT 6.5840 · Lab 1 · MapReduce

A Go implementation of [MapReduce](https://pdos.csail.mit.edu/6.824/labs/lab-mr.html). Workers request tasks over Unix-socket RPC and exchange data through files. The coordinator starts Reduce after all Map tasks finish and reassigns unfinished tasks after 10 seconds.

### Run the tests

Use Linux or WSL with Go 1.22+, GCC and Make.

```sh
cd 6.5840/src
make mr
```

This builds the binaries and plugins, then runs all seven tests with the Go race detector.
