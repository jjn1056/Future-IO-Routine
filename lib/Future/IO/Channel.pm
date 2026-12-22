package Future::IO::Channel;

use v5.24;
use strict;
use warnings;
use Carp qw(croak);
use Errno qw(EAGAIN EINTR EWOULDBLOCK);
use Future::IO 0.23 qw(POLLIN POLLOUT);
use Hash::Util::FieldHash qw(fieldhash);
use IO::Handle ();
use Future::IO::Routine::_Backend;

our $VERSION = '0.002000';

{
    package Future::IO::Channel::EncodeError;
    use overload '""' => sub { ${ $_[0] } }, fallback => 1;
}

# BEGIN port of IO-Async 0.805 lib/IO/Async/Channel.pm
#  2026-12-21  Use Future::IO for channel readiness and bound frame sizes.
#  You may distribute under the terms of either the GNU General Public License
#  or the Artistic License (the same terms as Perl itself)
#
#  (C) Paul Evans, 2011-2024 -- leonerd@leonerd.org.uk

my $DEFAULT_CODEC;
sub _default_codec
{
   $DEFAULT_CODEC ||= do {
      my $HAVE_SEREAL = defined eval {
         require Sereal::Encoder; require Sereal::Decoder };
      $HAVE_SEREAL ? "Sereal" : "Storable";
   };
}

sub new {
    my $class = shift;
    croak 'Expected option pairs' if @_ % 2;
    my %params = @_;
    my $limit = exists $params{max_frame_size} ? delete $params{max_frame_size} : 16_777_216;
    croak 'Invalid max_frame_size' unless defined $limit && !ref $limit && $limit =~ /\A[0-9]+\z/ && $limit && $limit <= 4_294_967_295;
    my $self = bless { max_frame_size => $limit, buffer => '' }, $class;
    $params{codec} //= _default_codec;
    $self->configure(%params);
    return $self;
}

sub configure {
    my $self = shift;
    croak 'Expected option pairs' if @_ % 2;
    my %params = @_;
    foreach (qw(on_recv on_eof)) {
        next unless exists $params{$_};
        croak "Can only configure $_ in async mode" unless ($self->{mode} // '') eq 'async';
        croak "Can only configure $_ on a read channel" unless $self->{direction} eq 'read';
        croak "Expected a callback for $_" if defined $params{$_} && ref $params{$_} ne 'CODE';
        $self->{$_} = delete $params{$_};
    }
    if (exists $params{codec}) {
        my $codec = delete $params{codec};
        my $make = defined($codec) && $self->can("_make_codec_$codec")
            or croak "Unrecognised codec name";
        @$self{qw(encode decode)} = $make->();
        $self->{codec} = $codec;
    }
    croak 'Unknown options: ' . join(', ', sort keys %params) if keys %params;
    $self->_pump if $self->{on_recv} || $self->{on_eof};
    return $self;
}

sub codec { $_[0]->{codec} }

sub _make_codec_Storable
{
   require Storable;

   return
      \&Storable::freeze,
      \&Storable::thaw;
}

sub _make_codec_Sereal
{
   require Sereal::Encoder;
   require Sereal::Decoder;

   my $encoder;
   my $decoder;

   # "thread safety" to Sereal::{Encoder,Decoder} means that the variables get
   # reset to undef in new threads. We should defend against that.

   return
      sub { ( $encoder ||= Sereal::Encoder->new )->encode( $_[0] ) },
      sub { ( $decoder ||= Sereal::Decoder->new )->decode( $_[0] ) };
}

my $default_encode;
sub encode
{
   my $self = shift;
   my ( $data ) = @_;
   croak 'Top-level undef is reserved for EOF' unless defined $data;

   my $bytes = ( ref $self ?
      $self->{encode} :
      $default_encode ||= do { ( $self->can( "_make_codec_" . _default_codec )->() )[0] }
   )->( $data );
   croak "Invalid frame size " . length($bytes) . " (limit $self->{max_frame_size})"
      if ref $self && length($bytes) > $self->{max_frame_size};
   return $bytes;
}

sub _decode { $_[0]->{decode}->($_[1]) }

sub setup_sync_mode {
    my ($self, $fh, $direction) = @_;
    binmode $fh or croak "Cannot set binary mode: $!";
    defined $fh->blocking(1) or croak "Cannot make channel blocking: $!";
    $self->{fh} = $fh;
    $self->{mode} = 'sync';
    $self->{direction} = $direction;
    delete $self->{backend};
}

sub setup_async_mode {
    my ($self, %args) = @_;
    my $backend = delete $args{backend} // Future::IO::Routine::_Backend->for_channel;
    my ($handle) = keys %args;
    croak 'Expected read_handle or write_handle' unless keys(%args) == 1 &&
        ($handle eq 'read_handle' || $handle eq 'write_handle');
    my $fh = $args{$handle};
    defined $fh->blocking(0) or croak "Cannot make channel nonblocking: $!";
    $self->{mode} = 'async';
    $self->{backend} = $backend;
    $self->{direction} = $handle eq 'read_handle' ? 'read' : 'write';
    $self->{fh} = $fh;
}

# A second Routine can inherit an unused endpoint of the first one.
# Commit the handoff only once the second launch owns its child.
sub _extract_read_handle  { $_[0]->_extract_handle('read') }
sub _extract_write_handle { $_[0]->_extract_handle('write') }

sub _extract_handle {
    my ($self, $direction) = @_;
    return undef unless $self->{mode};
    croak 'Cannot extract filehandle from a channel already in use'
        unless $self->{mode} eq 'async' && $self->{direction} eq $direction &&
            !$self->{used} && !$self->{finish} && !$self->{drain} && !$self->{eof};
    return $self->{fh};
}

sub _detach {
    my ($self) = @_;
    $self->{mode} = 'dead';
    delete @$self{qw(fh backend on_failure)};
}

sub send {
    my ($self, @args) = @_;
    die $self->{error} if defined $self->{error};
    croak 'Cannot send on a read channel' if ($self->{direction} // '') eq 'read';
    croak 'Recursive send during encoding' if $self->{encoding};
    croak 'Cannot ->send without being set up' unless $self->{mode} && $self->{mode} ne 'dead';
    local $@;
    my $record = eval { local $self->{encoding} = 1; $self->encode(@args) };
    if (!defined $record) {
        my $error = "Cannot encode message: $@";
        die bless \$error, 'Future::IO::Channel::EncodeError';
    }
    return $self->send_encoded($record);
}

sub send_encoded {
    my ($self, $record) = @_;
    croak 'Cannot ->send without being set up' unless $self->{mode} && $self->{mode} ne 'dead';
    croak 'Cannot send on a read channel' if ($self->{direction} // '') eq 'read';
    die $self->{error} if defined $self->{error};
    my $size = length($record) // 0;
    if (!$size || $size > $self->{max_frame_size}) {
        my $error = "Invalid frame size $size (limit $self->{max_frame_size})";
        die bless \$error, 'Future::IO::Channel::EncodeError';
    }
    my $bytes = pack('I', $size) . $record;
    $self->{used} = 1;
    return $self->_write_blocking($bytes) if $self->{mode} eq 'sync';
    return $self->_send_async($bytes);
}

sub recv {
    my $self = shift;
    croak 'Cannot ->recv without being set up' unless $self->{mode} && $self->{mode} ne 'dead';
    croak 'Cannot recv on a write channel' if ($self->{direction} // '') eq 'write';
    $self->{used} = 1;
    return $self->_recv_record if $self->{mode} eq 'sync';

    croak 'Expected option pairs' if @_ % 2;
    my %args = @_;
    for my $key (keys %args) {
        croak "Unknown recv option: $key" unless $key eq 'on_recv' || $key eq 'on_eof';
        croak "Expected a callback for $key" unless ref $args{$key} eq 'CODE';
    }
    my ($on_recv, $on_eof) = @args{qw(on_recv on_eof)};
    my $f = defined wantarray ? $self->{backend}->future : undef;
    if ($self->{drain}) {
        return $f->fail('Output closed', 'stopped') if $f;
        croak 'Output closed';
    }
    # A cancelled receive still occupies a FIFO position, but it need
    # not keep the caller's Future alive until the peer sends a message.
    my $observer = $f;
    $f->on_cancel(sub { undef $observer }) if $f;
    push @{$self->{on_result_queue}}, sub {
        my ($ch, $type, @result) = @_;
        if ($type eq 'recv') {
            $observer->done(@result) if $observer;
            $on_recv->($ch, @result) if $on_recv;
        }
        elsif ($type eq 'eof') {
            $observer->fail('EOF waiting for Channel recv', 'eof') if $observer;
            $on_eof->($ch) if $on_eof;
        }
        else {
            $observer->fail(@result) if $observer;
        }
    };
    $self->_pump;
    return $f;
}

# Future::IO supplies readiness instead of an IO::Async::Stream. Keep
# Channel's FIFO separate from the single poll driving the descriptor.
sub _pump {
    my ($self) = @_;
    $self->{used} = 1;
    return $self->_end_reads(fail => @{$self->{failure}}) if $self->{failure};
    return $self->_end_reads('eof') if $self->{eof};
    $self->_read_ready unless $self->{watch} || $self->{reading};
}

sub _end_reads {
    my ($self, $type, @details) = @_;
    my $queue = delete $self->{on_result_queue} // [];
    my $on_eof = delete $self->{on_eof};
    delete $self->{on_recv};
    # One exception must not leave other receivers or stop pending.
    local $@;
    my $error;
    push @$queue, sub { $on_eof->($self) } if $on_eof && $type eq 'eof';
    for my $callback (@$queue) {
        eval { $callback->($self, $type, @details); 1 } or $error //= $@;
    }
    $self->_complete_drain unless $self->{watch};
    die $error if defined $error;
}

sub close {
    my ($self) = @_;
    return unless $self->{mode} && $self->{mode} ne 'dead';
    if ($self->{mode} eq 'sync') {
        CORE::close $self->{fh} if defined fileno $self->{fh};
        $self->{mode} = 'dead';
        return;
    }
    return $self->_finish if $self->{direction} eq 'write';
    return if $self->{eof} || $self->{failure};
    $self->{eof} = 1;
    if ($self->{watch}) {
        # Cancelling a poll need not unregister the descriptor. Wake the
        # socket now and let the existing watch finish the physical close.
        shutdown $self->{fh}, 2 if -S $self->{fh};
    }
    else {
        CORE::close $self->{fh};
    }
    $self->_end_reads('eof');
    return;
}

# END port of IO::Async::Channel

# A step consumes at most the current header or payload. Leave later
# records in the kernel until the caller is ready to deliver another.
sub _read_step {
    my ($self) = @_;
    my $target = $self->{size} // 4;
    my $offset = length $self->{buffer};
    my $want = $target - $offset;
    $want = 65_536 if $want > 65_536;

    my $n;
    while (1) {
        $n = sysread $self->{fh}, $self->{buffer}, $want, $offset;
        last if defined $n;
        next if $! == EINTR;
        return ('wait') if $! == EAGAIN || $! == EWOULDBLOCK;
        return ('io', "Channel read failed: $!\n");
    }
    if (!$n) {
        return ('protocol', "Truncated frame payload\n") if defined $self->{size};
        return ('protocol', "Truncated frame header\n") if $offset;
        return ('eof');
    }
    return ('more') if $offset + $n < $target;

    local $@;
    if (!defined $self->{size}) {
        my $size = eval {
            my $length = unpack 'I', $self->{buffer};
            die "Invalid frame size $length" if !$length || $length > $self->{max_frame_size};
            $length;
        };
        return ('protocol', "Invalid frame header: $@") unless defined $size;
        $self->{size} = $size;
        $self->{buffer} = '';
        return ('more');
    }
    my $value = eval { $self->_decode($self->{buffer}) };
    return ('protocol', "Cannot decode frame: $@") unless defined $value;
    delete $self->{size};
    $self->{buffer} = '';
    return ('value', $value);
}

sub _write_step {
    my ($self, $frame, $offset) = @_;
    local $SIG{PIPE} = 'IGNORE';
    while (1) {
        my $n = syswrite $self->{fh}, $frame, length($frame) - $offset, $offset;
        return ('wrote', $n) if $n;
        return ('io', "Channel write made no progress\n") if defined $n;
        next if $! == EINTR;
        return ('wait') if $! == EAGAIN || $! == EWOULDBLOCK;
        return ('io', "Channel write failed: $!\n");
    }
}

sub _blocking_failure {
    my ($self, $error) = @_;
    $self->{error} = $error;
    $self->{buffer} = '';
    CORE::close $self->{fh};
    die $error;
}

sub _recv_record {
    my ($self) = @_;
    croak 'Cannot recv on a write channel' if ($self->{direction} // '') eq 'write';
    die $self->{error} if defined $self->{error};
    return undef if $self->{eof};

    while (1) {
        my ($status, $result) = $self->_read_step;
        next if $status eq 'more';
        return $result if $status eq 'value';
        if ($status eq 'eof') {
            $self->{eof} = 1;
            CORE::close $self->{fh};
            return undef;
        }
        $self->_blocking_failure($result // "Blocking channel read would block\n");
    }
}

sub _write_blocking {
    my ($self, $frame) = @_;
    my $offset = 0;
    while ($offset < length $frame) {
        my ($status, $result) = $self->_write_step($frame, $offset);
        $self->_blocking_failure($result // "Blocking channel write would block\n")
            unless $status eq 'wrote';
        $offset += $result;
    }
    return 1;
}

fieldhash my %dispatch_handles;

# The channel owns one poll, even if the current caller goes away. Some
# drivers remove their watch only after resolving the poll Future. Resume
# on the next loop turn so closing or reusing the descriptor is safe.
sub _watch {
    my ($self, $events) = @_;
    local $@;
    my $poll = eval { Future::IO->poll($self->{fh}, $events) };
    return $self->_fail("Channel poll failed: $@", 'io') unless $poll;
    return $self->_fail('Channel poll cancelled', 'io') if $poll->is_cancelled;
    return $self->_fail('Channel poll failed: ' . scalar $poll->failure, 'io')
        if $poll->is_failed;
    $self->{watch} = $poll;
    $poll->on_ready(sub {
        my ($ready) = @_;
        my $error = $ready->is_cancelled ? 'poll cancelled' : scalar $ready->failure;
        # A zero delay can settle inline. Give the driver one chance
        # to schedule a later turn, preserving any scheduling error.
        my $turn;
        for my $delay (0, 0.001) {
            local $@;
            $turn = eval { Future::IO->sleep($delay) };
            last if $turn && !$turn->is_ready;
            if (!$turn) {
                $error //= "timer failed: $@";
            }
            else {
                my $failure = $turn->is_cancelled ? 'timer cancelled' : scalar $turn->failure;
                $error //= $failure;
            }
            undef $turn;
        }
        if (!$turn) {
            # A failure callback can drop the last endpoint reference.
            # Pin just the handle to the driver's poll lifetime. Signal EOF
            # to a socket peer without freeing the descriptor for reuse.
            shutdown $self->{fh}, 2 if -S $self->{fh};
            $dispatch_handles{$ready} = delete $self->{fh};
            delete $self->{watch};
            return $self->_complete_drain if $self->{eof};
            $error //= 'timer completed inline';
            return $self->_reject("Channel readiness failed: $error", 'io');
        }
        $self->{watch} = $turn;
        $turn->on_ready(sub {
            my ($timer) = @_;
            delete $self->{watch};
            if ($self->{eof}) {
                CORE::close $self->{fh};
                return $self->_complete_drain;
            }
            $error //= $timer->is_cancelled ? 'timer cancelled' : scalar $timer->failure;
            return $self->_fail("Channel readiness failed: $error", 'io') if defined $error;
            $self->{direction} eq 'read' ? $self->_read_ready : $self->_write_ready;
        });
    });
}

sub _fail {
    my $self = shift;
    CORE::close $self->{fh} if defined fileno $self->{fh};
    return $self->_reject(@_);
}

sub _reject {
    my ($self, $message, $category) = @_;
    $self->{failure} = [$message, $category];
    $self->{on_failure}->($message, $category) if $self->{on_failure};
    $self->{buffer} = '';
    delete $self->{frame};
    return $self->_end_reads(fail => $message, $category) if $self->{direction} eq 'read';
    my @queued = map { $_->[1] } @{delete $self->{writes} // []};
    for my $f (@queued, delete $self->{sender}, $self->{finish}) {
        $f->fail($message, $category) if $f && !$f->is_ready;
    }
}

sub _complete_drain {
    my ($self) = @_;
    my $drain = $self->{drain} or return;
    return if $drain->is_ready;
    return $drain->fail(@{$self->{failure}}) if $self->{failure};
    return $drain->done;
}

sub _drain_future {
    my ($self) = @_;
    return $self->{drain} //= $self->{backend}->future;
}

sub _read_ready {
    my ($self) = @_;
    my $budget = 64;
    local $self->{reading} = 1;
    while (1) {
        unless ($self->{drain} || $self->{on_recv} || @{$self->{on_result_queue} // []}) {
            # An EOF observer can probe an empty stream. Leave the first
            # payload in the socket until someone asks for the message.
            return unless $self->{on_eof};
            return if defined $self->{size} || length $self->{buffer};
        }
        # Yield even when a busy writer keeps the socket readable.
        return $self->_watch(POLLIN) unless $budget--;
        my ($status, $value) = $self->_read_step;
        next if $status eq 'more';
        return $self->_watch(POLLIN) if $status eq 'wait';
        if ($status eq 'eof') {
            CORE::close $self->{fh} or return $self->_fail("Channel close failed: $!", 'io');
            $self->{eof} = 1;
            $self->_end_reads('eof');
            return;
        }
        return $self->_fail($value, $status) unless $status eq 'value';
        if (my $result = shift @{$self->{on_result_queue}}) {
            $result->($self, recv => $value);
        }
        elsif (my $on_recv = $self->{on_recv}) {
            $on_recv->($self, $value);
        }
        return if $self->{eof};
    }
}

sub _send_async {
    my ($self, $frame) = @_;
    my $f = $self->{backend}->future;
    return $f->fail('Input closed', 'stopped') if $self->{finish};
    return $f->fail(@{$self->{failure}}) if $self->{failure};
    if ($self->{sender}) {
        push @{$self->{writes}}, [$frame, $f];
        return $f;
    }
    $self->{sender} = $f;
    $self->{frame} = $frame;
    $self->{offset} = 0;
    $self->_write_ready;
    return $f;
}

sub _write_ready {
    my ($self) = @_;
    while (1) {
        while ($self->{offset} < length $self->{frame}) {
            my ($status, $result) = $self->_write_step($self->{frame}, $self->{offset});
            return $self->_watch(POLLOUT) if $status eq 'wait';
            return $self->_fail($result, $status) unless $status eq 'wrote';
            $self->{offset} += $result;
        }
        delete $self->{frame};
        my $sender = delete $self->{sender};
        # A callback may start a new send and request its own finish.
        if ($self->{writes} && (my $next = shift @{$self->{writes}})) {
            @$self{qw(frame sender)} = @$next;
            $self->{offset} = 0;
            $sender->done unless $sender->is_cancelled;
            next;
        }
        my $finishing = $self->{finish};
        $sender->done unless $sender->is_cancelled;
        $self->_close_writer if $finishing;
        return;
    }
}

sub _finish {
    my ($self) = @_;
    unless ($self->{finish}) {
        $self->{finish} = $self->{backend}->future;
        if ($self->{failure}) {
            $self->{finish}->fail(@{$self->{failure}});
        }
        else {
            $self->_close_writer unless $self->{sender};
        }
    }
    return Future::IO::Routine::_Backend::observe($self, 'finish');
}

sub _close_writer {
    my ($self) = @_;
    CORE::close $self->{fh} or return $self->_fail("Channel close failed: $!", 'io');
    $self->{finish}->done;
}

1;

__END__

=head1 NAME

Future::IO::Channel - Pass Perl values into or out of a Future::IO::Routine

=head1 SYNOPSIS

    use v5.40;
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
            while (my $values = $numbers->recv) {
                my $total = 0;
                $total += $_ for @$values;
                $totals->send(\$total);
            }
            return 0;
        },
    );

    $numbers->send([10, 20, 30])->get;
    my $result = $totals->recv->get;
    say $$result;    # 60
    $routine->stop->get;

=head1 DESCRIPTION

A channel is a one-way FIFO. A L<Future::IO::Routine> attaches the
handles when it starts a worker. In the parent the channel uses
L<Future::IO>. Inside the worker it uses blocking I/O. A forked closure
can use the original lexical variables as above. The worker also receives
the channels as arguments, inputs first and outputs second.

To connect workers directly, put the same unused channel in one
Routine's C<channels_out> and the other's C<channels_in>. Either worker
can start first. After the second launch succeeds the parent can no
longer use that channel. See L<Future::IO::Routine>.

Only exchange data with trusted processes. Deserialization can execute
code. Use references for portable messages. C<Storable> requires a
reference and C<undef> is reserved for EOF.

=head1 METHODS

=head2 new

    my $ch = Future::IO::Channel->new(codec => 'Storable');

The default codec is C<Sereal> if both halves are installed, otherwise
C<Storable>. Each channel chooses its own codec. C<max_frame_size>
limits the encoded record to 16 MiB by default, excluding the four-byte
length. Creating a channel requires no event loop.

=head2 send

    my $written = $requests->send([$id, \%options]);

Snapshots the message before returning. In the parent the Future succeeds
once all bytes have been written. Writes are ordered. Cancelling a Future
does not retract the bytes. In the worker C<send> blocks. An encoding
failure throws a C<Future::IO::Channel::EncodeError> before writing.

The frame size limit applies to one message. There is no limit on the
number of queued writes. Await each send or keep a bounded number in
flight. See L<Future::IO::Routine/Keeping writes bounded>.

=head2 encode

=head2 send_encoded

    my $bytes = $requests->encode([$id]);
    $requests->send_encoded($bytes)->get;

C<encode> returns a serialized record without the header. The class
method uses the default codec. Send the record on a channel using the
same codec. Like L<IO::Async::Channel>, an explicit channel prefixes the
record with its length using C<pack "I">. This is a local IPC format.

=head2 recv

    my $value = await $replies->recv;

In the parent each call takes one place in the receive queue. A Future
succeeds with one message or fails with category C<eof> at clean EOF.
Cancelling it discards that position's message. The next queued receiver
gets the next message. Inside the worker this method blocks and returns
C<undef> at EOF.

    $replies->recv(
        on_recv => sub ($ch, $value) { say $value->[0] },
        on_eof  => sub ($ch) { say "Finished" },
    );

=head2 configure

After attachment, set C<on_recv> and C<on_eof> on a parent reader for
ongoing notifications. A one-shot C<recv> has priority over C<on_recv>.
Use C<undef> to remove a handler. Choose the codec before launching.

An C<on_eof> handler alone can observe an empty stream. When a message
arrives the reader saves at most its four-byte header and waits for
C<recv>, C<on_recv> or a shutdown drain. Consume pending messages to
reach EOF. At EOF the channel notifies queued receivers in order, then
calls the ongoing handler. If a handler dies, the channel finishes these
notifications before propagating the first exception.

=head2 close

On a parent writer, finish queued writes and close the stream. The
returned Future can be awaited. A worker can still reply after seeing
EOF. Closing a parent reader ends pending receives immediately with
C<eof>. If a read watch is active, the socket is shut down and its
descriptor stays reserved until the backend removes the watch. Keep the
loop running and await the Routine's C<stop> to finish cleanup.

=head1 COPYRIGHT AND LICENSE

Copyright 2026 John Napiorkowski. Portions copyright Paul Evans.

This is free software. You may redistribute it or modify it under
the same terms as Perl 5 itself.

=cut
