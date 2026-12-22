use strict;
use warnings;
use Test2::V0;
use Future::IO::Channel 0.002000;
use Storable ();

my $class = 'Future::IO::Channel';
my $sereal = eval {
    require Sereal::Encoder;
    require Sereal::Decoder;
    Sereal::Encoder->new && Sereal::Decoder->new;
};

subtest 'codec selection' => sub {
    is $class->new->codec, $sereal ? 'Sereal' : 'Storable', 'prefer usable Sereal';
    like dies { $class->new(codec => 'CSV') }, qr/codec/i, 'unknown codec';
    is $class->new(codec => undef)->codec, $class->new->codec, 'undef uses the default';
    like dies { $class->new(wrong => 1) }, qr/wrong/, 'unknown option';
    like dies { $class->new('codec') }, qr/option/i, 'unpaired option';

    my $check = <<'PERL';
{
    package Sereal::Encoder;
    sub new { bless {}, shift }
    sub encode { Storable::freeze($_[1]) }
}
BEGIN {
    $INC{'Sereal/Encoder.pm'} = 1;
    unshift @INC, sub { die "decoder blocked\n" if $_[1] eq 'Sereal/Decoder.pm'; return };
}
use Future::IO::Channel;
use Storable ();
die 'broken fixture' unless length Sereal::Encoder->new->encode([42]);
my $class = 'Future::IO::Channel';
die 'missing fallback' unless $class->new->codec eq 'Storable';
eval { $class->new(codec => 'Sereal') };
die 'explicit codec must fail for the decoder' unless $@ =~ /decoder blocked/;
PERL
    is system($^X, '-Ilib', '-e', $check), 0, 'missing decoder in a fresh process';
};

subtest 'frame size limits' => sub {
    for my $limit (undef, 0, -1, 1.5, 'junk', "1\n", 4_294_967_296) {
        like dies { $class->new(max_frame_size => $limit) }, qr/size/i, 'invalid size';
    }
    for my $limit (1, 4_294_967_295) {
        ok lives { $class->new(max_frame_size => $limit) }, "accept boundary $limit";
    }
    my $channel = $class->new;
    like dies { $channel->encode(['x' x 16_777_217]) }, qr/size/i, 'default limit is 16 MiB';
};

for my $codec (qw(Storable Sereal)) {
    subtest $codec => sub {
        plan skip_all => 'Sereal unavailable' if $codec eq 'Sereal' && !$sereal;
        my $channel = $class->new(codec => $codec);
        is $channel->codec, $codec, 'explicit selection';

        my @values = (0, '', "\0\xff", "\x{03bb}", [undef], {n => 2});
        is $channel->_decode($channel->encode(\@values)), \@values, 'false values and nested undef';

        my $value = ['snapshot'];
        my $packet = $channel->encode($value);
        my $size = length $packet;
        my $exact = $class->new(codec => $codec, max_frame_size => $size);
        my $small = $class->new(codec => $codec, max_frame_size => $size - 1);
        ok lives { $exact->encode($value) }, 'limit is inclusive';
        like dies { $small->encode($value) }, qr/size/i, 'over limit';
        like dies { $channel->encode(undef) }, qr/undef/i, 'EOF reserved';
        ok dies { $channel->encode(sub {}) }, 'unencodable value';
        $value->[0] = 'mutated';
        my $copy = $channel->_decode($packet);
        is $copy, ['snapshot'], 'snapshot survives later mutation';
        $copy->[0] = 'changed';
        is $channel->_decode($packet), ['snapshot'], 'fresh copy on each decode';
    };
}

done_testing;
