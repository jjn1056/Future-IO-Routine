package Future::IO::Routine;

use v5.24;
use strict;
use warnings;
use Carp qw(croak);
use Future 0.52;
use Scalar::Util qw(weaken);
use Future::IO::Routine::_Backend;
use Future::IO::Routine::_Fork;

our $VERSION = '0.002000';

{
    package Future::IO::Routine::LaunchError;
    use overload '""' => sub { $_[0]{message} }, fallback => 1;

    sub DESTROY {
        my ($self) = @_;
        return if ${^GLOBAL_PHASE} eq 'DESTRUCT' || $self->{owner} != $$;
        local ($@, $!, $?);
        Future::IO::Routine::_detach_cleanup($self->{cleanup});
    }

    sub cleanup_future {
        my ($self) = @_;
        Carp::croak 'Launch error belongs to another process' unless $self->{owner} == $$;
        return Future::IO::Routine::_Backend::observe($self, 'cleanup');
    }
}

# A Function can check worker settings before it has channels or a loop.
# Only the first operation needs an awaitable Future from the backend.
sub _validate_launch {
    shift;
    return Future::IO::Routine::_Fork->validate_launch(@_);
}

sub _new_backend { Future::IO::Routine::_Backend->new }

sub new {
    my $class = shift;
    my $launch = $class->_validate_launch(channels_in => [], channels_out => [], @_);
    my $session = Future::IO::Routine::_Fork->launch($launch, $class->_new_backend);
    if (exists $session->{launch_error}) {
        # The exception owns the registered wait until it goes out of scope.
        my $cleanup = _exit_result(@$session{qw(pid status wait)}, 1);
        die bless {
            owner   => $$,
            message => "$session->{launch_error}",
            cleanup => $cleanup,
        }, 'Future::IO::Routine::LaunchError';
    }
    $session->{result} = _exit_result(@$session{qw(pid status wait)}, 0);
    # Either endpoint may already have failed by the time stop is called.
    my $first = $session->{transport_failure} = [];
    for my $channel (@{$session->{channels_in}}, @{$session->{channels_out}}) {
        next if ($channel->{mode} // '') eq 'dead';
        $channel->{on_failure} = sub { @$first = @_ unless @$first };
    }
    my $self = bless { owner => $$, session => $session }, $class;
    my ($on_finish, $on_return, $on_die) = @$launch{qw(on_finish on_return on_die)};
    if ($on_finish || $on_return || $on_die) {
        my $weak = $self;
        weaken $weak;
        my $wait = $session->{wait};
        $session->{result}->on_ready(sub {
            my ($result) = @_;
            my $routine = $weak or return;
            if ($result->is_failed && ($result->failure)[1] eq 'routine') {
                $on_die->($routine, scalar $result->failure) if $on_die;
                return;
            }
            $on_finish->($routine, scalar $wait->get) if $on_finish && $wait->is_done;
            $on_return->($routine, $result->get) if $on_return && $result->is_done;
        });
    }
    return $self;
}

# Neither EOF on the user stream nor collection of the PID alone tells
# us whether the child reported an exception. Leave user output untouched.
sub _exit_result {
    my ($pid, $status, $wait, $aborted) = @_;
    # The child closes its private stream just before _exit. A deferred
    # SIGCHLD can then land as the loop enters an indefinite poll. Give
    # Perl one more turn to dispatch it. Only the backend can collect
    # the PID, even if the timer fails or the child exits much later.
    my $wake;
    $status->on_ready(sub {
        return if $wait->is_ready;
        local $@;
        $wake = eval { Future::IO->sleep(0.005)->on_fail(sub {}) };
    });

    return Future->wait_all($status, $wait)->then(sub {
        my ($report, $collected) = @_;
        $wake->cancel if $wake && !$wake->is_ready;
        my $diagnostic = $report->is_done ? $report->result : undef;
        my $raw = $collected->is_done ? $collected->result : undef;
        if (!defined $raw) {
            my $error = $collected->is_failed ? scalar $collected->failure : 'no wait status';
            return Future->fail("Cannot reap worker $pid: $error", 'reap', $pid, undef, $diagnostic);
        }
        # The launch exception already reports the failed start. The
        # gated child is expected to exit unsuccessfully in that case.
        return Future->done if $aborted;
        if (!$report->is_done) {
            my $error = $report->is_failed ? scalar $report->failure : 'cancelled';
            return Future->fail("Cannot read worker $pid status: $error", 'reap', $pid, $raw, undef);
        }
        return Future->fail($diagnostic, 'routine', $pid, $raw, $diagnostic) if defined $diagnostic;
        my $signal = $raw & 0x7f;
        return Future->done($raw >> 8) unless $signal;
        my $cause = "died from signal $signal";
        return Future->fail("Worker $pid $cause", 'worker', $pid, $raw, $diagnostic);
    });
}

sub _session {
    my ($self) = @_;
    croak 'Routine belongs to another process' unless $self->{owner} == $$;
    return $self->{session};
}

sub id    { 'P' . $_[0]->_session->{pid} }
sub model { $_[0]->_session->{model} }

sub kill {
    my ($self, $signal) = @_;
    my $session = $self->_session;
    return 0 if $session->{wait}->is_ready;
    return CORE::kill $signal, $session->{pid};
}

sub result_future {
    my ($self) = @_;
    return Future::IO::Routine::_Backend::observe($self->_session, 'result');
}

sub stop {
    my ($self) = @_;
    my $session = $self->_session;
    _start_stop($session);
    return Future::IO::Routine::_Backend::observe($session, 'stop');
}

sub _start_stop {
    my ($session) = @_;
    return if $session->{stop};
    # Install the root before either channel can call back into stop.
    my $gate = $session->{backend}->future;
    my $first = $session->{transport_failure};
    $session->{stop} = $gate->then(sub { Future->wait_all(@_) })->then(sub {
        my $exit = pop;
        # Observe all private failures. The channel callbacks recorded
        # their order, which wait_all cannot recover from the results.
        $_->failure for grep { $_->is_failed } @_;
        my @exit = $exit->failure;
        if (@$first) {
            my ($message, $category) = @$first;
            return Future->fail($message, $category) unless @exit;
            chomp $message;
            return Future->fail("$message\n$exit[0]", $category, @exit[2..4]);
        }
        return Future->fail(@exit) if @exit;
        return Future->done;
    });

    # The child can be blocked on its output before reading the final
    # request. Drive both streams independently and keep the single wait.
    my @channels;
    for my $ch (@{$session->{channels_in}}) {
        push @channels, $ch->_finish unless $ch->{mode} eq 'dead';
    }
    my @outputs = grep { $_->{mode} ne 'dead' } @{$session->{channels_out}};
    push @channels, map { $_->_drain_future } @outputs;
    $gate->done(@channels, $session->{result});

    # Buffered EOF can invoke application code synchronously. Connect
    # every drain to the root first, then start all of them even if a
    # callback dies.
    local $@;
    my $error;
    for my $ch (@outputs) {
        eval { $ch->_pump; 1 } or $error //= $@;
    }
    die $error if defined $error;
}

sub DESTROY {
    my ($self) = @_;
    return if ${^GLOBAL_PHASE} eq 'DESTRUCT' || $self->{owner} != $$;
    local ($@, $!, $?);
    my $started = eval { _start_stop($self->{session}); 1 };
    my $error = $@;
    _detach_cleanup($self->{session}{stop});
    warn $error unless $started;
}

# Only a disappearing owner can detach work. A destructor cannot await a
# blocked pipe drain or a registered child, and every public observer may
# already have cancelled. Keep this one root until both streams and the
# backend's PID wait finish (just the status and wait on a failed launch).
sub _detach_cleanup {
    my ($root) = @_;
    $root->retain if $root && !$root->is_ready;
}


1;

__END__

=head1 NAME

Future::IO::Routine - Run a worker process over message channels with Future::IO

=head1 SYNOPSIS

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

=head1 DESCRIPTION

A C<Future::IO::Routine> runs a Perl subroutine in a child process.
The subroutine can make blocking calls while the parent continues to
service its event loop. It runs once and can stay alive for as many
messages as you like.

In the L</SYNOPSIS> the child keeps a running total. The parent sends
two batches of numbers and gets a reply for each. When the parent calls
L</stop>, the child sees end of input, leaves the loop and returns zero.

Each L<Future::IO::Channel> carries messages in one direction. In the
parent, C<send> and C<recv> return L<Future> objects. The example uses
C<get> at the top level. Inside an async subroutine, use C<await>.
At EOF a pending receive fails with the category C<eof>. In the child
both operations block, and C<recv> returns C<undef> at EOF.

A routine can send a progress report every thousand lines, or read
its entire input before sending one reply. For ordinary function
calls with arguments and return values, L<Future::IO::Function>
manages the workers and channels for you.

This is an attempt to make a L<Future::IO> version of
L<IO::Async::Routine>, for better or worse.

=head2 Requirements

C<Future::IO::Routine> requires B<Perl 5.24> or later and a POSIX
system with C<fork>. The separate L<Future::IO::Function> distribution
requires Perl 5.26. The standalone scripts in F<examples/> use Perl 5.40.

Choose a L<Future::IO> implementation before starting a routine.
It must support C<poll> for reading and writing, C<sleep> for timers
and C<waitpid> for a specific PID. Leave collection of that PID to
the backend.

The synopsis uses L<Future::IO/load_best_impl>. Automatic selection
does not check for C<waitpid>. If your application already configures
Future::IO, omit that call and use the application's backend.

=head2 Models

=head3 fork

By default the child starts with a copy of the parent's Perl state.
It can run a closure or a named function. A closure can use the
channels it captured before the fork. Changes to ordinary variables
in the child are private to that process.

A forked routine can have any number of inputs and outputs, including
none. Use C<setup> to change its environment or working directory and
C<keep_fds> to pass additional open handles.

=head3 spawn

The parent forks and the child starts a fresh Perl interpreter by
executing C<$^X> without a shell. Supply C<module> and C<func>,
exactly one input channel and exactly one output channel. C<new>
rejects C<code>, C<setup> and C<keep_fds> with this model.

The new interpreter receives the string directories from the parent's
C<@INC> in order. Loader hooks stay in the parent. Make sure the
interpreter can load this distribution, the worker module and the
codec chosen for each channel. Each channel keeps its frame size limit.

If the interpreter exits before it can load the worker startup code,
check the exit code and standard error. There is no fallback to the
C<fork> model. Both models leave standard output and standard error
available to the worker.

=head1 EVENTS

Pass these optional callbacks to L</new>. They run in the parent.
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

=head2 on_finish

Receives the Routine and the raw wait status, in the same format as
C<$?>. This callback runs when the parent has collected the status
and the child has reported no exception. It also runs if a signal
killed the child.

=head2 on_return

Receives the Routine and its integer exit code, from 0 to 255, on
normal exit. A nonzero code still counts as a normal exit. If both
callbacks are supplied, C<on_finish> runs first.

=head2 on_die

Receives the Routine and the exception text when the child reports an
exception during setup, module loading or execution. In this case
neither C<on_finish> nor C<on_return> runs. The exception also fails
L</result_future>.

=head1 PARAMETERS

L</new> takes the following named parameters and the callbacks listed
under L</EVENTS>. Supply either C<code> or the pair C<module> and C<func>.

=head2 model => STRING

Either C<fork> (the default) or C<spawn>. See L</Models>.

=head2 channels_in => ARRAY

An array reference of L<Future::IO::Channel> objects the child reads
from. The parent calls C<send> on these channels.

=head2 channels_out => ARRAY

An array reference of channels the child writes to. The parent calls
C<recv> on these channels. For a direct link between children see
L</Connecting two routines>.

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

=head2 code => CODE

A subroutine reference for the C<fork> model. The worker calls it in
scalar context. Return an exit code from 0 to 255. C<undef> means
zero. Send other results through an output channel.

Finish transactions and flush application buffers before returning.
The worker closes its channels and calls C<POSIX::_exit>.

=head2 module => STRING

The Perl package name of the worker module. The child loads it with
C<require> after any setup steps.

=head2 func => STRING

A bare function name in C<module>. The child looks it up with C<can>
and calls it with the same channels as C<code>. There is no class
argument.

    my $routine = Future::IO::Routine->new(
        model        => 'spawn',
        module       => 'MyApp::Worker',
        func         => 'run',
        channels_in  => [$in],
        channels_out => [$out],
    );

For example, F<MyApp/Worker.pm> could contain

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

=head2 setup => ARRAY

    setup => [env => { LANG => 'C' }, chdir => $workdir],

An optional array reference of ordered pairs for C<fork>. The child
applies the steps in order before calling C<code> or loading C<module>.
Each C<env> replaces the entire environment with the supplied hash.
Each C<chdir> changes the current directory, so relative paths, including
library directories, depend on earlier steps. Use absolute library
paths when changing directories. A failed step prevents the worker
function from running and fails C<result_future> with C<routine>.
Other setup operations throw during validation.

=head2 keep_fds => ARRAY

    keep_fds => [$read_handle],

An optional array reference of open filehandles for C<fork>. A numeric
descriptor is invalid. The worker keeps its standard streams, its
channels and the handles listed here. It disconnects other inherited
resources before running the callback. The parent's copies stay open.

PerlIO can still hold references to inherited descriptor numbers. To
prevent those references from interfering with new files or pipes, the
worker may keep a number open on F</dev/null> until the last PerlIO
handle for it closes. These replacements close on C<exec>. Leave room
under the descriptor limit for the worker's own files and sockets.

=head1 METHODS

=head2 new

    my $routine = Future::IO::Routine->new(code => $callback);

Starts one worker immediately. See L</PARAMETERS> and L</EVENTS> for
the named arguments. Only the creating process may call methods on the
returned Routine.

C<new> can return before the worker has loaded its module. A failure
in the parent throws an exception. A failure reported by the child
fails L</result_future>. See L</FAILURES>.

=head2 id

    my $id = $routine->id;

Returns the letter C<P> followed by the process ID, for example
C<P1234>. The operating system can reuse the PID after collection.

=head2 model

    my $model = $routine->model;

Returns C<fork> or C<spawn>.

=head2 kill

    my $sent = $routine->kill('TERM');

Sends a signal to the child. Returns the result of C<CORE::kill>, or
zero if the backend has already finished waiting for the child. Keep
the loop running until the backend collects the exit status.

=head2 result_future

    my $exit = $routine->result_future;
    my $code = $exit->get;

Returns a new L<Future> that completes with the exit code on normal
termination, including a nonzero code. A child exception, a fatal
signal or a failure to collect the status fails the Future.

The child reports its exit separately from its output. It can close
an output channel and keep running, or exit with replies still waiting
to be read. C<result_future> leaves those replies alone. If the child
is waiting for input or for space to write a reply, waiting for its
exit alone can block indefinitely.

=head2 stop

    $routine->stop->get;

Finishes queued writes and closes the worker's inputs while reading
its outputs. Receives already queued get their messages, EOF or an
error. New receives fail with C<stopped>. The parent discards any
unclaimed output.

The returned Future succeeds with an empty list once the channels
have closed and the worker has been reaped. C<stop> sends no signal.
A worker stuck in a blocking call can delay shutdown indefinitely.
See L</Shutdown deadlines>.

Some workers send a final reply after seeing EOF. To keep every reply,
close the input and read through output EOF before calling C<stop>.

    my $closed = $in->close;
    while (1) {
        my $next = $out->recv->await;
        last if $next->is_failed && ($next->failure)[1] eq 'eof';
        say $next->get->[0];
    }
    $closed->get;
    $routine->stop->get;

Each call to C<stop> or C<result_future> returns a separate Future.
Cancelling one leaves the worker, cleanup and other callers alone.
Dropping the last reference to the Routine starts a best-effort
shutdown. Keep the event loop running and await C<stop> if you need
to know when cleanup finishes.

=head1 EXAMPLES

=head2 Connecting two routines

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

=head2 Keeping writes bounded

A parent C<send> snapshots a message immediately. Its Future completes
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

=head2 Shutdown deadlines

Give a worker time to finish accepted requests before sending a signal.
This top-level example allows two seconds to drain and one second after
C<TERM>. It uses L<Future/wait_any> with a fresh C<stop> observer for
each timer. If the timer wins it cancels just that observer. The final
C<stop> waits for collection even after C<KILL>.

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
C<result_future> with C<worker>. An interrupted write can also fail
C<stop> with C<io>. Check for side effects before retrying interrupted
work.

=head2 Running the examples

Run these scripts from the distribution root. Set C<PERL_FUTURE_IO_IMPL>
to try a particular backend first.

    perl -Ilib examples/echo.pl hello world
    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/echo.pl hello world
    perl -Ilib examples/progress.pl README.md
    perl -Ilib examples/sqlite.pl
    perl -Ilib examples/pipeline.pl

F<examples/echo.pl> returns each message and sends a final count at EOF.
F<examples/progress.pl> reports byte counts as the child reads a file.
F<examples/sqlite.pl> keeps one database connection across transactions
and recovers from a rollback. Only this script needs L<DBI> and
L<DBD::SQLite>. F<examples/pipeline.pl> connects three workers and
returns a count for each HTTP status code.

=head1 FAILURES

=head2 Launch errors

Invalid arguments, an unsuitable backend or a failed C<fork> cause
C<new> to throw. The child waits for the parent to register its PID
before running any setup or application code.

If the parent fails to start the child after registering its PID, C<new>
throws a C<Future::IO::Routine::LaunchError>. It stringifies to the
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

Each C<cleanup_future> call returns an independent observer. Cancelling
one leaves collection running. Successful collection yields an empty
list, even if the child exits with an error. An unavailable
wait status fails the observer with C<reap> and the child PID.

=head2 Failed Futures

Inspect a failed Future with

    my ($message, $category, @details) = $future->failure;

C<result_future> reports C<routine>, C<worker> or C<reap>. C<stop>
can also report C<protocol> or C<io>.

=over 4

=item protocol

An incoming frame was malformed, incomplete or could not be decoded.

=item io

An I/O operation failed. Both C<protocol> and C<io> errors end the
affected stream.

=item routine

The child reported an exception during startup or execution.
The message is the child's diagnostic text.

=item worker

The worker died from a signal.

=item reap

The backend could not collect the exit status or the private status
stream failed.

=back

For C<routine>, C<worker> and C<reap>, C<@details> contains the PID,
raw wait status and child diagnostic, with C<undef> for unavailable
information.

C<stop> reports the first transport failure even if an earlier operation
already reported it. If worker exit also failed, C<stop> keeps the
transport category and includes the exit message and details. Use
C<result_future> to check the exit separately. Routine never retries
a message.

=head1 TRUST AND BLOCKING WORK

Use these channels only between trusted local processes. Deserializing
data may execute Perl code. Both models inherit the parent's privileges.
A forked callback can also read the parent's memory as it was at launch.
Closing inherited file descriptors does not isolate secrets.

Parent I/O is nonblocking. Forking, serialization and deserialization
still run synchronously in the parent. Bound message sizes and open new
database connections and other process-specific resources in the worker.

=head1 SEE ALSO

L<Future::IO>, L<Future::IO::Channel>, L<Future::IO::Function>

=head1 AUTHOR

John Napiorkowski E<lt>jjnapiork@cpan.orgE<gt>

=head1 COPYRIGHT AND LICENSE

Copyright 2026 John Napiorkowski. Portions copyright Paul Evans.

This is free software. You may redistribute it or modify it under
the same terms as Perl 5 itself.

=cut
