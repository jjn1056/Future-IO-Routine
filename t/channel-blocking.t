use strict;
use warnings;
use Test2::V0;
use Socket qw(AF_UNIX SOCK_STREAM);
use Future::IO::Channel;
use Storable ();

sub channel {
    my ($fh, $direction) = @_;
    my $ch = Future::IO::Channel->new(codec => 'Storable', max_frame_size => 1024);
    $ch->setup_sync_mode($fh, $direction);
    return $ch;
}

sub frame {
    my $bytes = Storable::freeze([$_[0]]);
    return pack('I', length $bytes) . $bytes;
}

sub endpoints {
    socketpair(my $reader, my $writer, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
    return ($reader, $writer);
}

sub put_bytes {
    my ($fh, $bytes) = @_;
    my $offset = 0;
    while ($offset < length $bytes) {
        my $n = syswrite $fh, $bytes, length($bytes) - $offset, $offset;
        die "write fixture: $!" unless $n;
        $offset += $n;
    }
}

sub reader {
    my ($fh, $writer) = endpoints();
    my $in = channel($fh, 'read');
    if (@_) {
        put_bytes($writer, $_[0]);
        close $writer or die "close: $!";
        return $in;
    }
    return ($in, $writer);
}

local $SIG{ALRM} = sub { die "blocking Channel test timed out\n" };
alarm 15;

subtest 'retain a short header or payload' => sub {
    my $bytes = frame("body\0\xff");
    for my $cut (1, 2, 3, 4, 5, 8, length($bytes) - 1) {
        my ($in, $writer) = reader();
        put_bytes($writer, substr $bytes, 0, $cut);
        # Drive the incremental reader before the kernel can combine both writes.
        $in->_read_step for 1 .. ($cut > 4 ? 2 : 1);
        put_bytes($writer, substr $bytes, $cut);
        close $writer or die "close: $!";
        is $in->recv, ["body\0\xff"], "split at byte $cut";
        is $in->recv, undef, 'boundary EOF';
    }
};

subtest 'only EOF between frames is clean' => sub {
    my $in = reader(frame(0) . frame('') . "\0\0");
    is [$in->recv, $in->recv], [[0], ['']], 'complete records first';
    like dies { $in->recv }, qr/header/i, 'two leftover bytes are truncation';
    like dies { $in->recv }, qr/header/i, 'truncation stays terminal';
    my $short = reader(substr frame('partial'), 0, -1);
    like dies { $short->recv }, qr/payload/i, 'short payload';
    my $clean = reader('');
    is [$clean->recv, $clean->recv], [undef, undef], 'stable clean EOF';
    like dies { Future::IO::Channel->new->recv }, qr/without being set up/, 'unattached channel';
};

subtest 'malformed frames terminate the stream' => sub {
    for my $bad (pack('I', 0), pack('I', 1025), pack('I', 0xffffffff), pack('I', 3) . 'bad') {
        my ($fh, $writer) = endpoints();
        my $in = channel($fh, 'read');
        put_bytes($writer, $bad . frame('too late'));
        my $error = dies { $in->recv };
        like $error, length($bad) == 4 ? qr/size/i : qr/decode/i, 'invalid length or payload';
        ok !defined fileno($fh), 'bad stream closed immediately';
        is dies { $in->recv }, $error, 'no attempt to resynchronize';
    }
};

subtest 'directions and pre-write failure' => sub {
    my ($in, $writer) = reader();
    my $out = channel($writer, 'write');
    like dies { $in->send(1) }, qr/send|write/i, 'cannot send on reader';
    like dies { $out->recv }, qr/recv|read/i, 'cannot receive on writer';

    for my $bad (undef, sub {}, ['a' x 1024]) {
        my $error = dies { $out->send($bad) };
        isa_ok $error, 'Future::IO::Channel::EncodeError';
        like "$error", qr/encode/i, 'stringifiable pre-write exception';
    }
    ok $out->send([undef, 'small']), 'send fallback on same endpoint';
    is $in->recv, [undef, 'small'], 'fallback is first complete frame';
};

subtest 'broken peer is terminal with local SIGPIPE protection' => sub {
    my ($reader, $writer) = endpoints();
    my $out = channel($writer, 'write');
    close $reader or die "close: $!";
    my $signals = 0;
    my $handler = sub { ++$signals };
    local $SIG{PIPE} = $handler;
    my $error = dies { $out->send(['first']) };
    like $error, qr/write/i, 'write failed';
    ok !ref($error), 'transport failure is distinct from encode error';
    is $signals, 0, 'no SIGPIPE delivered';
    is $SIG{PIPE}, $handler, 'caller handler restored';
    ok !defined fileno($writer), 'failed writer closed';
    is dies { $out->send(undef) }, $error, 'transport failure stays terminal';
};

alarm 0;
done_testing;
