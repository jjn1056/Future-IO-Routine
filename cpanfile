requires 'perl', '5.024';
requires 'Future', '0.52';
requires 'Future::IO', '0.23';
requires 'Carp';
requires 'Errno';
requires 'Fcntl';
requires 'Hash::Util::FieldHash';
requires 'IO::Handle';
requires 'overload';
requires 'POSIX';
requires 'Scalar::Util';
requires 'Socket';
requires 'Storable';
requires 'Struct::Dumb', '0.14';

recommends 'Sereal::Encoder';
recommends 'Sereal::Decoder';

on 'test' => sub {
    requires 'Cwd';
    requires 'File::Temp';
    requires 'Test2::V0', '0.000159';
    requires 'Test::Pod', '1.41';
};

on 'develop' => sub {
    requires 'DBI';
    requires 'DBD::SQLite';
    requires 'Dist::Zilla', '6.030';
    requires 'Dist::Zilla::Plugin::MetaJSON';
    requires 'Dist::Zilla::Plugin::MetaNoIndex';
    requires 'Dist::Zilla::Plugin::MetaProvides::Package';
    requires 'Dist::Zilla::Plugin::Prereqs::FromCPANfile';
    requires 'Dist::Zilla::Plugin::PkgVersion';
    requires 'Dist::Zilla::Plugin::ReadmeAnyFromPod';
};
