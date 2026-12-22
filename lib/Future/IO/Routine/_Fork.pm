package Future::IO::Routine::_Fork;

use v5.24;
use strict;
use warnings;
use Carp qw(croak);
use Errno qw(EBADF ECHILD EINTR);
use Fcntl qw(F_GETFD F_SETFD FD_CLOEXEC);
use Future::IO 0.23;
use Future::IO::Channel;
use POSIX ();
use Scalar::Util qw(blessed openhandle refaddr);
use Socket qw(AF_UNIX SOCK_STREAM);
use Struct::Dumb qw(readonly_struct);

our $VERSION = '0.002000';

sub validate_launch {
    my $class = shift;
    croak 'Expected option pairs' if @_ % 2;
    my %args = @_;
    my %unknown = %args;
    delete @unknown{qw(model code module func setup keep_fds channels_in channels_out on_finish on_return on_die)};
    croak 'Unknown options: ' . join(', ', sort keys %unknown) if keys %unknown;

    $args{model} = 'fork' unless exists $args{model};
    my $model = $args{model};
    croak 'Expected model to be fork or spawn'
        unless defined $model && !ref $model && ($model eq 'fork' || $model eq 'spawn');
    if ($model eq 'spawn') {
        croak "Cannot use $_ with spawn" for grep { exists $args{$_} } qw(code setup keep_fds);
    }

    for my $key (qw(on_finish on_return on_die)) {
        croak "Expected a callback for $key" if exists $args{$key} && ref $args{$key} ne 'CODE';
    }
    # Function can validate an entry point before it has any channels.
    # A real launch always supplies both lists, even when empty.
    if (exists $args{channels_in} || exists $args{channels_out}) {
        my %seen;
        for my $key (qw(channels_in channels_out)) {
            $args{$key} = [] unless exists $args{$key};
            my $channels = $args{$key};
            croak "Expected an array of channels for $key" unless ref $channels eq 'ARRAY';
            croak "Cannot run spawn without exactly one channel in $key"
                if $model eq 'spawn' && @$channels != 1;
            for my $ch (@$channels) {
                croak "Expected a Future::IO::Channel in $key"
                    unless blessed($ch) && $ch->isa('Future::IO::Channel');
                croak 'Duplicate channel in Routine' if $seen{refaddr $ch}++;
            }
            $args{$key} = [@$channels];
        }
    }

    if (exists $args{code}) {
        croak 'Cannot combine code with module or func' if exists $args{module} || exists $args{func};
        croak 'Expected code to be a callback' unless ref $args{code} eq 'CODE';
    }
    else {
        my ($module, $func) = @args{qw(module func)};
        my $name = qr/[A-Za-z_][A-Za-z_0-9]*/;
        croak 'Expected code or a Perl module name and func'
            unless defined $module && !ref $module && $module =~ /\A$name(?:::$name)*\z/;
        croak 'Expected a bare func name'
            unless defined $func && !ref $func && $func =~ /\A$name\z/;
    }
    if (exists $args{keep_fds}) {
        $class->_validate_handles($args{keep_fds});
        $args{keep_fds} = [@{$args{keep_fds}}];
    }
    $args{setup} = _snapshot_setup($args{setup}) if exists $args{setup};
    return \%args;
}

sub _snapshot_setup {
    my ($steps) = @_;
    croak 'Expected setup to be an array of pairs'
        unless ref $steps eq 'ARRAY' && !blessed($steps) && @$steps % 2 == 0;
    my @copy = @$steps;
    for (my $i = 0; $i < @copy; $i += 2) {
        my ($op, $value) = @copy[$i, $i + 1];
        croak 'Expected env or chdir in setup' unless defined $op && !ref $op;
        if ($op eq 'env') {
            croak 'Expected env to be a hash of names and values'
                unless ref $value eq 'HASH' && !blessed($value);
            my %env = %$value;
            for my $key (keys %env) {
                croak 'Invalid env name' unless length($key) && $key !~ /[=\0]/;
                croak "Invalid env value for $key"
                    unless defined $env{$key} && !ref $env{$key} && $env{$key} !~ /\0/;
            }
            $copy[$i + 1] = \%env;
        }
        elsif ($op eq 'chdir') {
            croak 'Expected chdir to be a directory name'
                unless defined $value && !ref $value && length($value) && $value !~ /\0/;
        }
        else {
            croak "Unknown setup operation: $op";
        }
    }
    return \@copy;
}

sub _validate_handles {
    my ($class, $handles) = @_;
    croak 'Expected keep_fds to be an array of handles' unless ref $handles eq 'ARRAY';
    for my $fh (@$handles) {
        croak 'Expected a live filehandle in keep_fds'
            unless openhandle($fh) && defined fileno($fh) && fileno($fh) >= 0
                && defined fcntl($fh, F_GETFD, 0);
    }
}

sub _status_channel {
    # Independent of the caller's codec and size limit.
    return Future::IO::Channel->new(codec => 'Storable', max_frame_size => 65_536);
}

# BEGIN port of IO-Async 0.805 lib/IO/Async/Routine.pm
#  2026-12-21  Attach channel handles to the Future::IO backend.
#  You may distribute under the terms of either the GNU General Public License
#  or the Artistic License (the same terms as Perl itself)
#
#  (C) Paul Evans, 2012-2024 -- leonerd@leonerd.org.uk

readonly_struct ChannelSetup => [qw( chan myfd otherfd )];

sub _create_channels_in
{
   my $self = shift;

   my @channels_in;

   foreach my $ch ( @{ $self->{channels_in} || [] } ) {
      my ( $rd, $wr );
      unless( $rd = $ch->_extract_read_handle ) {
         ( $rd, $wr ) = _socketpair();
      }
      push @channels_in, ChannelSetup( $ch, $wr, $rd );
   }

   return @channels_in;
}

sub _create_channels_out
{
   my $self = shift;

   my @channels_out;

   foreach my $ch ( @{ $self->{channels_out} || [] } ) {
      my ( $rd, $wr );
      unless( $wr = $ch->_extract_write_handle ) {
         ( $rd, $wr ) = _socketpair();
      }
      push @channels_out, ChannelSetup( $ch, $rd, $wr );
   }

   return @channels_out;
}

sub _adopt_channels_in
{
   my $backend = shift;
   my ( @channels_in ) = @_;

   foreach ( @channels_in ) {
      my $ch = $_->chan;
      next unless $_->myfd;
      $ch->setup_async_mode( backend => $backend, write_handle => $_->myfd );
   }
}

sub _adopt_channels_out
{
   my $backend = shift;
   my ( @channels_out ) = @_;

   foreach ( @channels_out ) {
      my $ch = $_->chan;
      next unless $_->myfd;
      $ch->setup_async_mode( backend => $backend, read_handle => $_->myfd );
   }
}

# END port of IO::Async::Routine

sub _socketpair {
    socketpair(my $rd, my $wr, AF_UNIX, SOCK_STREAM, 0) or croak "socketpair: $!";
    return ($rd, $wr);
}

sub launch {
    my ($class, $launch, $backend) = @_;
    my @in = _create_channels_in($launch);
    my @out = _create_channels_out($launch);
    my @all = (@in, @out);
    pipe(my $gate, my $start) or croak "start pipe: $!";
    pipe(my $reader, my $writer) or croak "status pipe: $!";
    my $status = _status_channel();
    $status->setup_async_mode(read_handle => $reader, backend => $backend);
    my $report = _status_channel();
    $report->setup_sync_mode($writer, 'write');
    my @parent = map { $_->myfd } grep { $_->myfd } @all;
    my @child = map { $_->otherfd } @all;

    # Never cache an allowlist of descriptor numbers across launches.
    $class->_validate_handles($launch->{keep_fds} // []);
    defined(my $pid = fork) or croak "fork: $!";
    if (!$pid) {
        close $_ for (@parent, $reader, $start);
        _child($launch, $gate, $report, @child);
        POSIX::_exit(1);
    }
    close $_ for ($gate, $writer);

    local $@;
    my $wait;
    unless (eval {
        $wait = Future::IO->waitpid($pid);
        die "Expected a Future\n" unless blessed($wait) && $wait->isa('Future');
        die "Cancelled\n" if $wait->is_cancelled;
        die scalar $wait->failure if $wait->is_failed;
        1;
    }) {
        my $error = $@;
        close $_ for ($start, @parent, $reader);
        _collect_unregistered($pid);
        croak "waitpid registration for $pid failed: $error";
    }

    # From here on the backend alone owns collection, including on failure.
    my $diagnostic;
    unless (eval {
        die "Worker $pid exited before start\n" if $wait->is_ready;
        $diagnostic = $status->recv->then(
            sub { Future->done($_[0][0]) },
            sub { $_[1] eq 'eof' ? Future->done(undef) : Future->fail(@_) },
        );
        die "Worker status setup failed: " . scalar $diagnostic->failure
            if $diagnostic->is_failed;
        # At most one private record. The normal EOF path closes itself.
        $diagnostic->on_done(sub { close $reader if defined fileno $reader });
        _adopt_channels_in($backend, @in);
        _adopt_channels_out($backend, @out);
        _start_child($start);
        1;
    }) {
        my $error = $@;
        close $_ for ($start, @parent);
        for my $item (@all) {
            next unless $item->myfd;
            delete @{$item->chan}{qw(mode direction fh backend)};
        }
        # Return just the registered cleanup to Routine. A gate write
        # can fail while the private reader still has an active poll.
        return {
            launch_error => $error,
            pid          => $pid,
            wait         => $wait,
            status       => $diagnostic // $backend->future->done(undef),
        };
    }

    close $start;
    for my $item (@all) {
        $item->chan->_detach unless $item->myfd;
        close $item->otherfd;
    }
    return {
        pid      => $pid,
        model    => $launch->{model},
        channels_in  => $launch->{channels_in},
        channels_out => $launch->{channels_out},
        wait     => $wait,
        status   => $diagnostic,
        backend  => $backend,
    };
}

sub _collect_unregistered {
    my ($pid) = @_;
    while (1) {
        my $rc = waitpid($pid, 0);
        return if $rc == $pid || $! == ECHILD;
        next if $! == EINTR;
        croak "waitpid for unregistered child $pid failed: $!";
    }
}

sub _start_child {
    my ($fh) = @_;
    local $SIG{PIPE} = 'IGNORE';
    while (1) {
        my $n = syswrite $fh, 'S';
        return if $n;
        next if !defined $n && $! == EINTR;
        croak "Cannot start worker: $!";
    }
}

sub _child {
    my ($launch, $gate, $report, @handles) = @_;
    my $ret;
    local $SIG{__DIE__};
    local $SIG{__WARN__};
    my $ok = eval {
        # Clear both Perl and native loop handlers, including SIGCHLD.
        for my $signal (keys %SIG) {
            next if $signal =~ /\A(?:__|KILL|STOP)/;
            $SIG{$signal} = 'DEFAULT';
        }
        POSIX::sigprocmask(POSIX::SIG_SETMASK(), POSIX::SigSet->new)
            or die "Cannot reset signal mask: $!";

        while (1) {
            my $n = sysread $gate, my $byte, 1;
            next if !defined $n && $! == EINTR;
            POSIX::_exit(1) unless $n && $byte eq 'S';
            last;
        }
        close $gate;
        _isolate(@handles, $report->{fh}, @{$launch->{keep_fds} // []});
        if ($launch->{model} eq 'spawn') {
            _spawn($launch, @handles, $report->{fh});
        }
        $ret = _run($launch, @handles);
        1;
    };
    _finish_child($ok, $@, $ret, $report, @handles);
}

sub _run {
    my ($launch, @handles) = @_;
    my @steps = @{$launch->{setup} // []};
    while (@steps) {
        my ($op, $value) = splice @steps, 0, 2;
        if ($op eq 'env') {
            %ENV = %$value;
        }
        else {
            chdir $value or die "Cannot chdir to $value: $!\n";
        }
    }

    my $code = $launch->{code};
    if (!$code) {
        my ($module, $func) = @$launch{qw(module func)};
        (my $file = "$module.pm") =~ s{::}{/}g;
        require $file;
        $code = $module->can($func) or die "Module '$module' has no '$func'\n";
    }
    # As in IO::Async::Routine, closures see the very objects passed to
    # the constructor. Named entries receive inputs followed by outputs.
    my @channels = (@{$launch->{channels_in}}, @{$launch->{channels_out}});
    my $inputs = @{$launch->{channels_in}};
    for my $ch (@channels) {
        $ch->setup_sync_mode(shift @handles, $inputs-- > 0 ? 'read' : 'write');
    }
    my $ret = $code->(@channels);
    $_->close for @channels;
    return $ret // 0;
}

# Pass launch data as argv, never as source. Keep the parent's order of
# library directories, without carrying Perl hooks across interpreters.
my $bootstrap = <<'PERL';
# Keep hooks installed in this interpreter, e.g. by PERL5OPT.
my @args = splice @ARGV, 0, 9;
@INC = ((grep { ref } @INC), splice @ARGV);
require Future::IO::Routine::_Fork;
Future::IO::Routine::_Fork::_bootstrap(@args);
PERL

sub _spawn {
    my ($launch, @handles) = @_;
    my @fds;
    for my $fh (@handles) {
        defined fcntl($fh, F_SETFD, 0) or die "Cannot pass worker descriptor: $!";
        push @fds, fileno $fh;
    }
    my @dirs = grep { defined && !ref && length && !/\0/ } @INC;
    my @options = map { ($_->codec, $_->{max_frame_size}) }
        @{$launch->{channels_in}}, @{$launch->{channels_out}};
    no warnings 'exec';
    exec { $^X } $^X, '-e', $bootstrap, '--', @fds, @$launch{qw(module func)},
        @options, @dirs;
    die "Cannot exec $^X: $!\n";
}

sub _adopt {
    my ($mode, $fd) = @_;
    open my $fh, $mode, $fd or die "Cannot adopt worker descriptor $fd: $!";
    defined fcntl($fh, F_SETFD, FD_CLOEXEC) or die "Cannot protect worker descriptor $fd: $!";
    return $fh;
}

sub _bootstrap {
    my ($input, $output, $status, $module, $func, $ic, $il, $oc, $ol) = @_;
    my $writer = _adopt('>&=', $status);
    my $report = _status_channel();
    $report->setup_sync_mode($writer, 'write');
    my ($read, $write, $ret);
    my $ok = eval {
        $read = _adopt('<&=', $input);
        $write = _adopt('>&=', $output);
        my $launch = { module => $module, func => $func };
        $launch->{channels_in} = [Future::IO::Channel->new(codec => $ic, max_frame_size => $il)];
        $launch->{channels_out} = [Future::IO::Channel->new(codec => $oc, max_frame_size => $ol)];
        $ret = _run($launch, $read, $write);
        1;
    };
    _finish_child($ok, $@, $ret, $report, $read, $write);
}

sub _finish_child {
    my ($ok, $error, $ret, $report, @handles) = @_;
    for my $fh (@handles) {
        close $fh if $fh && defined fileno $fh;
    }
    if (!$ok) {
        my $text = eval { substr("$error", 0, 4096) };
        $text = 'Worker failed' unless defined $text && length $text;
        eval { $report->send([$text]) };
    }
    close $report->{fh} if defined fileno $report->{fh};
    POSIX::_exit($ok ? $ret : 1);
}

sub _isolate {
    my %keep = map { fileno($_) => 1 } @_;
    open my $null, '+<', '/dev/null' or die "Cannot open /dev/null: $!";
    my $source = fileno $null;
    $keep{$source} = 1;

    if (my $fds = _open_fds()) {
        for my $fd (@$fds) {
            _disconnect_fd($fd, $source) unless $fd < 3 || $keep{$fd};
        }
    }
    else {
        my $limit = POSIX::sysconf(POSIX::_SC_OPEN_MAX());
        die "Cannot determine open file limit: $!" unless defined $limit && $limit > 0;
        for (my $fd = 3; $fd < $limit; ++$fd) {
            _disconnect_fd($fd, $source) unless $keep{$fd};
        }
    }
    close $null or die "Cannot close /dev/null: $!";
}

sub _open_fds {
    for my $dir (qw(/proc/self/fd /dev/fd)) {
        opendir(my $dh, $dir) or next;
        my $directory = fileno $dh;
        local $! = 0;
        my @fds = grep { /\A[0-9]+\z/ } readdir $dh;
        my $error = 0 + $!;
        closedir $dh or die "Cannot close $dir: $!";
        next if $error;
        # Ignore empty or static directories that do not even list this open handle.
        next unless grep { $_ == $directory } @fds;
        return [grep { $_ != $directory } @fds];
    }
    return;
}

sub _disconnect_fd {
    my ($fd, $source) = @_;
    while (1) {
        last if defined POSIX::close($fd);
        return if $! == EBADF;
        next if $! == EINTR;
        die "Cannot close inherited descriptor $fd: $!";
    }

    # POSIX::close cannot clear PerlIO's per-number reference count.
    # A fresh pipe reusing such a number can stay open after Perl close.
    # Let PerlIO close this replacement so only aliased numbers stay busy.
    defined POSIX::dup2($source, $fd) or die "Cannot replace descriptor $fd: $!";
    open my $slot, '+<&=', $fd or die "Cannot wrap descriptor $fd: $!";
    defined fcntl($slot, F_SETFD, FD_CLOEXEC) or die "Cannot protect descriptor $fd: $!";
    close $slot or die "Cannot release descriptor $fd: $!";
}

1;
