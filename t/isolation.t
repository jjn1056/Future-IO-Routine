use strict;
use warnings;

# Reserve low numbers before the test driver opens any native descriptors.
# A new child pipe must not reuse a number still counted by PerlIO.
my @handles;
BEGIN {
    @handles = map { open my $fh, '<', '/dev/null' or die "open: $!"; $fh } 1..16;
}

use Test2::V0;
use lib 't/lib';
use Driver;
use Fcntl qw(F_GETFD FD_CLOEXEC);
use Errno qw(EACCES EBADF EPERM);
use POSIX ();
use Socket qw(AF_INET AF_UNIX SOCK_STREAM INADDR_LOOPBACK pack_sockaddr_in);

my ($force_sysconf, $denied);
BEGIN {
    *CORE::GLOBAL::opendir = sub (*$) {
        if ($force_sysconf && caller eq 'Future::IO::Routine::_Fork') {
            ++$denied;
            $! = EACCES;
            return;
        }
        return CORE::opendir($_[0], $_[1]);
    };
}
use Future::IO::Channel;
use Future::IO::Routine;

local $SIG{ALRM} = sub { die "isolation test timed out\n" };
alarm 20;

sub pair {
    socketpair(my $a, my $b, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
    return ($a, $b);
}

sub collect {
    my ($r, $out) = @_;
    is (($out->recv->await->failure)[1], 'eof', 'read through EOF');
    my $s = $r->_session;
    is $s->{wait}->get, 0, 'normal exit';
    is [$s->{status}->get], [undef], 'no diagnostic';
    is waitpid($s->{pid}, POSIX::WNOHANG()), -1, 'worker collected';
}

sub disconnected {
    my ($fh) = @_;
    my $flags = fcntl($fh, F_GETFD, 0);
    return $! == EBADF unless defined $flags;
    return ($flags & FD_CLOEXEC) && -c $fh && (stat $fh)[6] == (stat '/dev/null')[6];
}

sub check_isolation {
    socket(my $listener, AF_INET, SOCK_STREAM, 0) or die "socket: $!";
    if (bind($listener, pack_sockaddr_in(0, INADDR_LOOPBACK))) {
        listen($listener, 1) or die "listen: $!";
    }
    else {
        die "bind: $!" unless $! == EACCES || $! == EPERM;
        note 'Loopback bind restricted, checking descriptor isolation with an unbound socket';
    }
    my ($server, $peer) = pair();
    my ($other, $another) = pair();
    defined(my $raw = POSIX::dup(fileno $server)) or die "dup: $!";
    pipe(my $rd, my $wr) or die "pipe: $!";
    my $handler = sub {};
    local $SIG{USR1} = $handler;
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        keep_fds => [$rd],
        code => sub {
            my ($in, $out) = @_;
            my @kept = map { defined fcntl($_, F_GETFD, 0) ? 1 : 0 }
                (\*STDIN, \*STDOUT, \*STDERR, $rd);
            my @live = grep { !disconnected($_) } ($listener, $server, $peer, $other, $another, $wr);
            my $raw_closed = !defined(POSIX::dup($raw)) && $! == EBADF;
            pipe(my $reader, my $writer) or die "child pipe: $!";
            close $writer or die "close writer: $!";
            defined $reader->blocking(0) or die "nonblocking: $!";
            my $n = sysread $reader, my $buf, 1;
            $out->send([\@kept, scalar @live, $raw_closed ? 1 : 0, ref($SIG{USR1}) ? 1 : 0,
                $n // "read failed: $!", $denied]);
            sysread($rd, my $allowed, 1) == 1 or die "pipe read: $!";
            $out->send([$allowed]);
            return 0;
        },
    );
    defined POSIX::close($raw) or die "close raw: $!";
    my ($kept, $live, $closed, $signal, $n, $attempts) = @{$output->recv->get};
    is $kept, [1, 1, 1, 1], 'standard streams and allowed handle open';
    is $live, 0, 'unlisted Perl handles are closed or point to close-on-exec /dev/null';
    ok $closed, 'unlisted raw descriptor closed';
    is $signal, 0, 'child reset signal handler';
    is $n, 0, 'fresh child pipe reaches EOF after closing its writer';
    is $attempts, 2, 'both descriptor directories denied' if $force_sysconf;
    is $SIG{USR1}, $handler, 'parent signal handler unchanged';
    ok defined(fcntl($listener, F_GETFD, 0)), 'parent socket descriptor still open';
    is syswrite($other, 'p'), 1, 'parent socket still writable';
    is sysread($another, my $byte, 1), 1, 'parent socket still readable';
    is $byte, 'p', 'parent socket intact';
    close $server or die "close: $!";
    my $peer_read = sysread $peer, my $buf, 1;
    is $peer_read, 0, 'unrelated peer sees EOF while worker still lives';
    is syswrite($wr, 'x'), 1, 'release child';
    my $allowed_byte = $output->recv->get;
    is $allowed_byte, ['x'], 'explicit pipe preserved';
    collect($r, $output);
}

subtest 'only standard streams, channels and authorized handles survive' => \&check_isolation;
subtest 'isolation with only sysconf available' => sub {
    $force_sysconf = 1;
    check_isolation();
    $force_sysconf = 0;
};

subtest 'a reused number grants no permission' => sub {
    pipe(my $rd, my $wr) or die "pipe: $!";
    my $handles = [$rd];
    my $fd = fileno $rd;
    my $stale = sub {
        Future::IO::Routine->new(code => sub {}, keep_fds => $handles);
    };
    close $rd or die "close: $!";
    pipe(my $replacement, my $other) or die "pipe: $!";
    is fileno($replacement), $fd, 'reused descriptor';
    like dies { $stale->() }, qr/keep_fds/, 'closed handle rejected despite number reuse';
    is syswrite($other, 'n'), 1, 'replacement still writable';
    is sysread($replacement, my $buf, 1), 1, 'replacement still readable';
};

subtest 'a second worker cannot use or keep alive a copied Routine' => sub {
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            my ($in, $out) = @_;
            $out->send(['ready']);
            $out->send([defined $in->recv ? 'unexpected message' : 'eof']);
            return 0;
        },
    );
    is scalar $output->recv->get, ['ready'], 'first worker alive';
    my ($second_in, $second_out) = map { Future::IO::Channel->new } 1..2;
    my $second = Future::IO::Routine->new(channels_in => [$second_in], channels_out => [$second_out], code => sub {
        my ($in, $out) = @_;
        eval { $r->kill(0) };
        my $write = $@;
        eval { $r->result_future };
        $out->send([$write, $@]);
        $in->recv;
        return 0;
    });
    my $errors = $second_out->recv->get;
    like $_, qr/(?:owner|process|pid)/i, 'inherited Routine rejected synchronously'
        for @$errors;
    $input->close->get;
    is scalar $output->recv->get, ['eof'], 'second worker released first worker input';
    collect($r, $output);
    $second_in->send(['return'])->get;
    collect($second, $second_out);
};

alarm 0;
done_testing;
