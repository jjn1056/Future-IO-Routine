# NAME

Future::IO::Routine - Run a worker process over message channels with Future::IO

# SYNOPSIS

    use v5.24;
    use warnings;
    use Future::IO;
    use Future::IO::Channel;
    use Future::IO::Routine;

    Future::IO->load_best_impl;

    my $numbers = Future::IO::Channel->new;
    my $totals  = Future::IO::Channel->new;

    my $routine = Future::IO::Routine->new(
        channels_in  => [$numbers],
        channels_out => [$totals],

        code => sub {
            my ($in, $out) = @_;
            my $total = 0;

            while (defined(my $batch = $in->recv)) {
                $total += $_ for @$batch;
                $out->send([$total]);
            }
            return 0;
        },
    );

    for my $batch ([10, 20], [5]) {
        $numbers->send($batch)->get;
        say $totals->recv->get->[0];     # 30, then 35
    }

    $routine->stop->get;

# DESCRIPTION

A `Future::IO::Routine` runs a Perl subroutine in a child process.
The subroutine can make blocking calls while the parent continues to
service its event loop. It runs once and can stay alive for as many
messages as you like.

In the ["SYNOPSIS"](#synopsis) the child keeps a running total. The parent sends
two batches of numbers and gets a reply for each. When the parent calls
["stop"](#stop), the child sees end of input, leaves the loop and returns zero.

Each [Future::IO::Channel](https://metacpan.org/pod/Future%3A%3AIO%3A%3AChannel) carries messages in one direction. In the
parent, `send` and `recv` return [Future](https://metacpan.org/pod/Future) objects. The example uses
`get` at the top level. Inside an async subroutine, use `await`.
At EOF a pending receive fails with the category `eof`. In the child
both operations block, and `recv` returns `undef` at EOF.

A routine can send a progress report every thousand lines, or read
its entire input before sending one reply. For ordinary function
calls with arguments and return values, [Future::IO::Function](https://metacpan.org/pod/Future%3A%3AIO%3A%3AFunction)
manages the workers and channels for you.

This is an attempt to make a [Future::IO](https://metacpan.org/pod/Future%3A%3AIO) version of
[IO::Async::Routine](https://metacpan.org/pod/IO%3A%3AAsync%3A%3ARoutine), for better or worse.

## Requirements

`Future::IO::Routine` requires **Perl 5.24** or later and a POSIX
system with `fork`. The separate [Future::IO::Function](https://metacpan.org/pod/Future%3A%3AIO%3A%3AFunction) distribution
requires Perl 5.26. The standalone scripts in `examples/` use Perl 5.40.

Choose a [Future::IO](https://metacpan.org/pod/Future%3A%3AIO) implementation before starting a routine.
It must support `poll` for reading and writing, `sleep` for timers
and `waitpid` for a specific PID. Leave collection of that PID to
the backend.

The synopsis uses ["load\_best\_impl" in Future::IO](https://metacpan.org/pod/Future%3A%3AIO#load_best_impl). Automatic selection
does not check for `waitpid`. If your application already configures
Future::IO, omit that call and use the application's backend.

## Models

### fork

By default the child starts with a copy of the parent's Perl state.
It can run a closure or a named function. A closure can use the
channels it captured before the fork. Changes to ordinary variables
in the child are private to that process.

A forked routine can have any number of inputs and outputs, including
none. Use `setup` to change its environment or working directory and
`keep_fds` to pass additional open handles.

### spawn

The parent forks and the child starts a fresh Perl interpreter by
executing `$^X` without a shell. Supply `module` and `func`,
exactly one input channel and exactly one output channel. `new`
rejects `code`, `setup` and `keep_fds` with this model.

The new interpreter receives the string directories from the parent's
`@INC` in order. Loader hooks stay in the parent. Make sure the
interpreter can load this distribution, the worker module and the
codec chosen for each channel. Each channel keeps its frame size limit.

If the interpreter exits before it can load the worker startup code,
check the exit code and standard error. There is no fallback to the
`fork` model. Both models leave standard output and standard error
available to the worker.

# EVENTS

Pass these optional callbacks to ["new"](#new). They run in the parent.
Keep a reference to the Routine until it finishes if you want to
receive the callbacks.

    my $task = Future::IO::Routine->new(
        code => sub { return 23 },

        on_finish => sub {
            my ($routine, $status) = @_;
            say $routine->id, " finished with status $status";
        },
        on_return => sub {
            my ($routine, $code) = @_;
            say "Returned $code";
        },
        on_die => sub {
            my ($routine, $exception) = @_;
            warn $exception;
        },
    );

    $task->stop->get;

## on\_finish

Receives the Routine and the raw wait status, in the same format as
`$?`. This callback runs when the parent has collected the status
and the child has reported no exception. It also runs if a signal
killed the child.

## on\_return

Receives the Routine and its integer exit code, from 0 to 255, on
normal exit. A nonzero code still counts as a normal exit. If both
callbacks are supplied, `on_finish` runs first.

## on\_die

Receives the Routine and the exception text when the child reports an
exception during setup, module loading or execution. In this case
neither `on_finish` nor `on_return` runs. The exception also fails
["result\_future"](#result_future).

# PARAMETERS

["new"](#new) takes the following named parameters and the callbacks listed
under ["EVENTS"](#events). Supply either `code` or the pair `module` and `func`.

## model => STRING

Either `fork` (the default) or `spawn`. See ["Models"](#models).

## channels\_in => ARRAY

An array reference of [Future::IO::Channel](https://metacpan.org/pod/Future%3A%3AIO%3A%3AChannel) objects the child reads
from. The parent calls `send` on these channels.

## channels\_out => ARRAY

An array reference of channels the child writes to. The parent calls
`recv` on these channels. For a direct link between children see
["Connecting two routines"](#connecting-two-routines).

Each list defaults to an empty array. The worker receives all inputs
first, then all outputs, in the order given.

    channels_in  => [$requests],
    channels_out => [$replies, $progress],
    code => sub {
        my ($in, $out, $updates) = @_;
        # ...
    },

Choose the codec and frame size limit when creating each channel.
The default codec is Sereal when both Sereal modules are installed,
otherwise Storable. Use references for messages that work with either
codec.

## code => CODE

A subroutine reference for the `fork` model. The worker calls it in
scalar context. Return an exit code from 0 to 255. `undef` means
zero. Send other results through an output channel.

Finish transactions and flush application buffers before returning.
The worker closes its channels and calls `POSIX::_exit`.

## module => STRING

The Perl package name of the worker module. The child loads it with
`require` after any setup steps.

## func => STRING

A bare function name in `module`. The child looks it up with `can`
and calls it with the same channels as `code`. There is no class
argument.

    my $routine = Future::IO::Routine->new(
        model        => 'spawn',
        module       => 'MyApp::Worker',
        func         => 'run',
        channels_in  => [$in],
        channels_out => [$out],
    );

For example, `MyApp/Worker.pm` could contain

    package MyApp::Worker;
    use v5.24;
    use warnings;

    sub run {
        my ($in, $out) = @_;
        while (defined(my $line = $in->recv)) {
            $out->send([uc $line->[0]]);
        }
        return 0;
    }

    1;

## setup => ARRAY

    setup => [env => { LANG => 'C' }, chdir => $workdir],

An optional array reference of ordered pairs for `fork`. The child
applies the steps in order before calling `code` or loading `module`.
Each `env` replaces the entire environment with the supplied hash.
Each `chdir` changes the current directory, so relative paths, including
library directories, depend on earlier steps. Use absolute library
paths when changing directories. A failed step prevents the worker
function from running and fails `result_future` with `routine`.
Other setup operations throw during validation.

## keep\_fds => ARRAY

    keep_fds => [$read_handle],

An optional array reference of open filehandles for `fork`. A numeric
descriptor is invalid. The worker keeps its standard streams, its
channels and the handles listed here. It disconnects other inherited
resources before running the callback. The parent's copies stay open.

PerlIO can still hold references to inherited descriptor numbers. To
prevent those references from interfering with new files or pipes, the
worker may keep a number open on `/dev/null` until the last PerlIO
handle for it closes. These replacements close on `exec`. Leave room
under the descriptor limit for the worker's own files and sockets.

# METHODS

## new

    my $routine = Future::IO::Routine->new(code => $callback);

Starts one worker immediately. See ["PARAMETERS"](#parameters) and ["EVENTS"](#events) for
the named arguments. Only the creating process may call methods on the
returned Routine.

`new` can return before the worker has loaded its module. A failure
in the parent throws an exception. A failure reported by the child
fails ["result\_future"](#result_future). See ["FAILURES"](#failures).

## id

    my $id = $routine->id;

Returns the letter `P` followed by the process ID, for example
`P1234`. The operating system can reuse the PID after collection.

## model

    my $model = $routine->model;

Returns `fork` or `spawn`.

## kill

    my $sent = $routine->kill('TERM');

Sends a signal to the child. Returns the result of `CORE::kill`, or
zero if the backend has already finished waiting for the child. Keep
the loop running until the backend collects the exit status.

## result\_future

    my $exit = $routine->result_future;
    my $code = $exit->get;

Returns a new [Future](https://metacpan.org/pod/Future) that completes with the exit code on normal
termination, including a nonzero code. A child exception, a fatal
signal or a failure to collect the status fails the Future.

The child reports its exit separately from its output. It can close
an output channel and keep running, or exit with replies still waiting
to be read. `result_future` leaves those replies alone. If the child
is waiting for input or for space to write a reply, waiting for its
exit alone can block indefinitely.

## stop

    $routine->stop->get;

Finishes queued writes and closes the worker's inputs while reading
its outputs. Receives already queued get their messages, EOF or an
error. New receives fail with `stopped`. The parent discards any
unclaimed output.

The returned Future succeeds with an empty list once the channels
have closed and the worker has been reaped. `stop` sends no signal.
A worker stuck in a blocking call can delay shutdown indefinitely.
See ["Shutdown deadlines"](#shutdown-deadlines).

Some workers send a final reply after seeing EOF. To keep every reply,
close the input and read through output EOF before calling `stop`.

    my $closed = $in->close;
    while (1) {
        my $next = $out->recv->await;
        last if $next->is_failed && ($next->failure)[1] eq 'eof';
        say $next->get->[0];
    }
    $closed->get;
    $routine->stop->get;

Each call to `stop` or `result_future` returns a separate Future.
Cancelling one leaves the worker, cleanup and other callers alone.
Dropping the last reference to the Routine starts a best-effort
shutdown. Keep the event loop running and await `stop` if you need
to know when cleanup finishes.

# EXAMPLES

## Connecting two routines

Use the same channel as the output of one routine and the input of
the next. Either routine can start first. Leave the channel unused in
the parent between launches. Once both workers have started, the
parent has no end of the channel and the workers communicate directly.

    my $link = Future::IO::Channel->new;
    my $source = Future::IO::Routine->new(
        channels_out => [$link],
        code => sub { $link->send([42]); return 0 },
    );
    my $sink = Future::IO::Routine->new(
        channels_in => [$link],
        code => sub { return $link->recv->[0] },
    );
    say $sink->result_future->get;     # 42
    $source->stop->get;
    $sink->stop->get;

## Keeping writes bounded

A parent `send` snapshots a message immediately. Its Future completes
when all bytes have been written. The worker may still have work to do.
A slow worker can leave many encoded messages queued in parent memory.

For a worker that replies once per request, queue the read before sending
and wait for both operations before starting the next request.

    for my $request (@requests) {
        my $reply = $out->recv;
        $in->send($request)->get;
        process_reply($reply->get);
    }

If the worker produces several replies per request, keep a reader active
while writing. Otherwise both ends can fill their sockets and wait for
the other to read. Cancelling a send leaves its bytes in the queue.

## Shutdown deadlines

Give a worker time to finish accepted requests before sending a signal.
This top-level example allows two seconds to drain and one second after
`TERM`. It uses ["wait\_any" in Future](https://metacpan.org/pod/Future#wait_any) with a fresh `stop` observer for
each timer. If the timer wins it cancels just that observer. The final
`stop` waits for collection even after `KILL`.

    use Future;

    for my $step ([2, 'TERM'], [1, 'KILL']) {
        my ($seconds, $signal) = @$step;
        my $stop = $routine->stop;
        Future->wait_any($stop, Future::IO->sleep($seconds))->get;
        last unless $stop->is_cancelled;
        $routine->kill($signal);
    }
    $routine->stop->get;

Collection can take longer than the deadlines. A fatal signal fails
`result_future` with `worker`. An interrupted write can also fail
`stop` with `io`. Check for side effects before retrying interrupted
work.

## Running the examples

Run these scripts from the distribution root. Set `PERL_FUTURE_IO_IMPL`
to try a particular backend first.

    perl -Ilib examples/echo.pl hello world
    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/echo.pl hello world
    perl -Ilib examples/progress.pl README.md
    perl -Ilib examples/sqlite.pl
    perl -Ilib examples/pipeline.pl

`examples/echo.pl` returns each message and sends a final count at EOF.
`examples/progress.pl` reports byte counts as the child reads a file.
`examples/sqlite.pl` keeps one database connection across transactions
and recovers from a rollback. Only this script needs [DBI](https://metacpan.org/pod/DBI) and
[DBD::SQLite](https://metacpan.org/pod/DBD%3A%3ASQLite). `examples/pipeline.pl` connects three workers and
returns a count for each HTTP status code.

# FAILURES

## Launch errors

Invalid arguments, an unsuitable backend or a failed `fork` cause
`new` to throw. The child waits for the parent to register its PID
before running any setup or application code.

If the parent fails to start the child after registering its PID, `new`
throws a `Future::IO::Routine::LaunchError`. It stringifies to the
launch diagnostic. The worker callback never runs. The backend still
owns collection, so keep the loop running. To wait for cleanup before
stopping the loop, catch the exception in the creating process.

    my $routine = eval { Future::IO::Routine->new(code => $callback) };
    unless ($routine) {
        my $error = $@;
        if (ref($error) eq 'Future::IO::Routine::LaunchError') {
            my $cleanup = $error->cleanup_future;
            $cleanup->await;
            warn scalar $cleanup->failure if $cleanup->is_failed;
        }
        die $error;
    }

Each `cleanup_future` call returns an independent observer. Cancelling
one leaves collection running. Successful collection yields an empty
list, even if the child exits with an error. An unavailable
wait status fails the observer with `reap` and the child PID.

## Failed Futures

Inspect a failed Future with

    my ($message, $category, @details) = $future->failure;

`result_future` reports `routine`, `worker` or `reap`. `stop`
can also report `protocol` or `io`.

- protocol

    An incoming frame was malformed, incomplete or could not be decoded.

- io

    An I/O operation failed. Both `protocol` and `io` errors end the
    affected stream.

- routine

    The child reported an exception during startup or execution.
    The message is the child's diagnostic text.

- worker

    The worker died from a signal.

- reap

    The backend could not collect the exit status or the private status
    stream failed.

For `routine`, `worker` and `reap`, `@details` contains the PID,
raw wait status and child diagnostic, with `undef` for unavailable
information.

`stop` reports the first transport failure even if an earlier operation
already reported it. If worker exit also failed, `stop` keeps the
transport category and includes the exit message and details. Use
`result_future` to check the exit separately. Routine never retries
a message.

# TRUST AND BLOCKING WORK

Use these channels only between trusted local processes. Deserializing
data may execute Perl code. Both models inherit the parent's privileges.
A forked callback can also read the parent's memory as it was at launch.
Closing inherited file descriptors does not isolate secrets.

Parent I/O is nonblocking. Forking, serialization and deserialization
still run synchronously in the parent. Bound message sizes and open new
database connections and other process-specific resources in the worker.

# SEE ALSO

[Future::IO](https://metacpan.org/pod/Future%3A%3AIO), [Future::IO::Channel](https://metacpan.org/pod/Future%3A%3AIO%3A%3AChannel), [Future::IO::Function](https://metacpan.org/pod/Future%3A%3AIO%3A%3AFunction)

# AUTHOR

John Napiorkowski <jjnapiork@cpan.org>

# COPYRIGHT AND LICENSE

Copyright 2026 John Napiorkowski. Portions copyright Paul Evans.

This is free software. You may redistribute it or modify it under
the same terms as Perl 5 itself.
