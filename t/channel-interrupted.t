use strict;
use warnings;
use Test2::V0;
use Errno qw(EINTR);
use Socket qw(AF_UNIX SOCK_STREAM);

# Interrupt the first syscall in each direction. Pass later calls on to
# the real socket, limiting their size to exercise the channel's offsets.
my ($reads, $writes);
BEGIN {
    *CORE::GLOBAL::syswrite = sub (*$;$$) {
        my $size = $_[2] // length($_[1]);
        if (caller eq 'Future::IO::Channel') {
            if (!$writes++) { $! = EINTR; return undef }
            $size = 3 if $size > 3;
        }
        return CORE::syswrite($_[0], $_[1], $size, $_[3] // 0);
    };
    *CORE::GLOBAL::sysread = sub (*\$$;$) {
        my $size = $_[2];
        if (caller eq 'Future::IO::Channel') {
            if (!$reads++) { $! = EINTR; return undef }
            $size = 1;
        }
        return CORE::sysread($_[0], ${$_[1]}, $size, $_[3] // 0);
    };
}
use Future::IO::Channel;

local $SIG{ALRM} = sub { die "interrupted I/O test timed out\n" };
alarm 10;
socketpair(my $reader, my $writer, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
my ($in, $out) = map { Future::IO::Channel->new } 1..2;
$in->setup_sync_mode($reader, 'read');
$out->setup_sync_mode($writer, 'write');
my $message = '0123456789' x 5;
$out->send([$message]);
$out->send([0]);
close $writer or die "close: $!";
is [$in->recv, $in->recv, $in->recv], [[$message], [0], undef], 'two intact records then EOF';
ok $reads > 50 && $writes > 15, 'both directions exercised partial I/O';
alarm 0;
done_testing;
