# Reviewing Future::IO::Routine

Use Paul Evans’s [IO-Async 0.805 source](https://cpan.metacpan.org/authors/id/P/PE/PEVANS/IO-Async-0.805.tar.gz) alongside this tree. Each adapted source file and test identifies its upstream file. The companion Function checkout has the cross-implementation test in `xt/io-async.t`.

## Where each responsibility lives

| Source | What to check |
| --- | --- |
| `Channel.pm` | The codec, length prefix, blocking worker calls and order of queued receives follow `IO::Async::Channel`. The parent uses one Future::IO poll per active channel in place of an IO::Async::Stream. |
| `Routine/_Fork.pm` | Compare the creation and adoption of channel handles with `IO::Async::Routine`. The parent relinquishes a direct worker link only after the second launch succeeds. |
| `Routine.pm` | A worker starts during construction. The exit Future joins diagnostic input and collection of a specific PID. Shutdown also waits for every writer and reader still owned by the parent. |
| `Routine/_Backend.pm` | An attached channel needs poll and sleep. Starting a process also requires waitpid. The application chooses the backend. |

Function checks launch settings through Routine before it creates any channels. Its first operation obtains a backend from Routine and the pool reuses it to create awaitable Futures. The pool has one Channel encoder to snapshot requests on submission. Workers pass those bytes directly to `send_encoded`, so changing an argument after submission cannot affect a queued call. See `t/prepared.t` here and `t/dispatch.t` and `t/configure.t` in Function.

## Why the lifetime rules matter

* An EOF handler alone can inspect an empty stream. As soon as bytes arrive, Channel holds at most the header until a consumer or drain takes over. A caller waiting for EOF behind unread output must also arrange to consume it.
* In the IOAsync adapter, the read-ready callback can resolve the poll before removing its watch. A cancelled poll can still be registered. Reader close reports EOF immediately, shuts down the socket to wake the watch and releases the descriptor on a later turn. The zero-delay timer also protects normal reads and writes from descriptor reuse during dispatch. If it completes inline, the adapter tries a one-millisecond delay. See `t/channel-async.t` and `t/channel-close.t`.
* Routine uses socket pairs for application channels. Its private diagnostic pipe runs to worker EOF. A raw pipe supplied through the internal setup method has no socket shutdown operation. Its pending poll needs peer activity or EOF to wake.
* A worker can close its diagnostic pipe just before Perl dispatches SIGCHLD. In that interval a single five-millisecond wake lets the loop process a deferred signal. It never collects a PID or sets a worker deadline. The backend owns the only wait. See `t/exit.t`.
* Register every drain before invoking callbacks on buffered output. The first EOF exception is rethrown after notification. The other drains and the exit Future remain connected. Keep the loop running when catching a callback exception.
* The stream and child count for one shutdown is fixed, so `Future->wait_all` owns that work. Function uses Future::Selector for its changing worker pool. Cancelling a public observer unlinks it without cancelling cleanup. The one `retain` protects pending cleanup when a Routine or launch exception disappears before it can be awaited. See `t/ownership.t` and `t/stop.t`.

## Repeating the checks

Run from this directory with the chosen backend installed. The examples require Perl 5.40, DBI and DBD::SQLite. Stress runs default to 1,000 workers. They alternate between cancelled receives and round trips, require descriptor reuse and check that each child was already collected.

```sh
FIO_TEST_BACKEND=UV prove -lr t
FIO_TEST_BACKEND=IOAsync prove -lr t
FIO_TEST_BACKEND=UV prove -lv xt/examples.t
FIO_TEST_BACKEND=IOAsync prove -lv xt/worker-stress.t
PERL_FUTURE_NO_XS=1 FIO_TEST_BACKEND=UV prove -lv xt/worker-stress.t
```

The author tests and this note stay outside the CPAN archive. The examples ship with it. The hosted workflow runs examples on the modern Perl jobs and adds the stress test when launched manually.
