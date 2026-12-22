use v5.24;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Channel;
use Future::IO::Routine;
use POSIX qw(SIGKILL WNOHANG);

local $SIG{ALRM} = sub { die "termination test timed out\n" };
alarm 20;

subtest 'a grace period can expire without cancelling shutdown' => sub {
    my $out = Future::IO::Channel->new;
    my $r = Future::IO::Routine->new(
        channels_out => [$out],
        code => sub {
            $SIG{TERM} = 'IGNORE';
            $_[0]->send([$$]);
            sleep 30;
            return 1;
        },
    );
    my ($pid) = @{$out->recv->get};
    my $pending = $out->recv;
    my $stop = $r->stop;
    for my $signal (qw(TERM KILL)) {
        my $observer = $r->stop;
        Future->wait_any($observer, Future::IO->sleep(0.01))->get;
        ok $observer->is_cancelled && !$stop->is_ready, "timer expired before $signal";
        ok $r->kill($signal), "sent $signal to a live worker";
    }
    my (undef, $category, $dead, $raw) = $stop->await->failure;
    is [$category, $dead, $raw & 127], ['worker', $pid, SIGKILL], 'signal and PID reported';
    is (($pending->failure)[1], 'eof', 'waiting reader saw EOF');
    is waitpid($pid, WNOHANG), -1, 'worker already reaped';
    is $r->kill('KILL'), 0, 'no more signals after collection';
};

subtest 'death while the worker withholds reads releases a blocked write' => sub {
    my ($in, $out) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$in], channels_out => [$out],
        code => sub {
            $_[1]->send([$$]);
            sleep 30;
            return 1;
        },
    );
    my ($pid) = @{$out->recv->get};
    my $send = $in->send(['x' x 4_194_304]);
    my $stop = $r->stop;
    ok !$send->is_ready && !$stop->is_ready, 'pending write holds shutdown open';
    ok $r->kill('KILL'), 'worker killed';
    my (undef, $category, $dead, $raw) = $stop->await->failure;
    is [$category, $dead, $raw & 127], ['io', $pid, SIGKILL], 'transport and exit both reported';
    is (($send->failure)[1], 'io', 'blocked sender failed');
    is (($r->result_future->failure)[1], 'worker', 'independent exit status');
    is waitpid($pid, WNOHANG), -1, 'worker already reaped';
};

alarm 0;
done_testing;
