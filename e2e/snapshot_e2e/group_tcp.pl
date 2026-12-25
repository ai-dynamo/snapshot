# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# The CPU workload image has Perl. A receives, B sends. Only the uncaptured
# sidecar accepts a new connection after restore.
use strict;
use warnings;
use IO::Socket::INET;
use Socket qw(SOL_SOCKET SO_KEEPALIVE SO_RCVBUF SO_SNDBUF sockaddr_in inet_ntoa);

my ($role, $host) = @ARGV;
my $control = '/snapshot-control';
my $status = '/tmp/snapshot-status';
# Consecutive words make missing or duplicated blocks visible.
my $payload = pack('N*', 0..65535);
$SIG{PIPE} = 'IGNORE';
$| = 1;

sub listener {
    my ($port) = @_;
    my $s = IO::Socket::INET->new(LocalPort => $port, Listen => 4, ReuseAddr => 1)
        or die "listen: $!";
    setsockopt($s, SOL_SOCKET, SO_RCVBUF, pack('i', 4096)) or die "receive buffer: $!";
    return $s;
}

sub connect_to {
    my ($ip, $port) = @_;
    my $s = IO::Socket::INET->new(PeerAddr => $ip, PeerPort => $port, Proto => 'tcp')
        or die "connect $ip:$port: $!";
    return $s;
}

sub send_all {
    my ($s, $data) = @_;
    while (length $data) {
        my $n = syswrite($s, $data) or die "write: $!";
        substr($data, 0, $n, '');
    }
}

sub expect {
    my ($s, $want) = @_;
    my $data = '';
    while (length($data) < length($want)) {
        sysread($s, $data, length($want) - length($data), length($data))
            or die "short read after " . length($data) . " bytes: $!";
    }
    die "corrupt stream" unless $data eq $want;
}

sub queue_data {
    my ($s) = @_;
    setsockopt($s, SOL_SOCKET, SO_KEEPALIVE, pack('i', 1)) or die "keepalive: $!";
    setsockopt($s, SOL_SOCKET, SO_SNDBUF, pack('i', 524288)) or die "send buffer: $!";
    send_all($s, $payload);
    # Linux TIOCOUTQ counts bytes the other end has yet to acknowledge.
    # The receiver does not read until restore, so its window stays closed.
    my $q = pack('i', 0);
    ioctl($s, 0x5411, $q) or die "outgoing queue: $!";
    my $queued = unpack('i', $q);
    die "no queued data" unless $queued > 0;
    print "$queued bytes queued\n";
}

sub signal_ready {
    my ($name, $dir) = @_;
    $dir //= $control;
    open my $f, '>', "$dir/$name" or die "$name: $!";
    close $f or die "$name: $!";
}

sub wait_for_restore {
    mkdir $status;
    signal_ready('ready-for-snapshot', $status);
    select undef, undef, undef, 0.1 until -e "$status/restore-complete";
    alarm 45;
}

if ($role eq 'sidecar') {
    my $listener = listener(7101);
    while (my $s = $listener->accept) {
        while (sysread($s, my $data, 64)) {
            send_all($s, $data);
        }
    }
} elsif ($role eq 'receiver') {
    my $listener = listener(7100);
    signal_ready('listening');
    my $peer = $listener->accept or die "accept: $!";
    wait_for_restore();
    expect($peer, $payload . 'end');
    send_all($peer, 'ack');
} else {
    my $peer = connect_to($host, 7100);
    my $sidecar = connect_to($host, 7101);
    send_all($sidecar, 'before');
    expect($sidecar, 'before');

    my $listener = listener(7102);
    my $local = connect_to($peer->sockhost, 7102);
    my $other = $listener->accept or die "accept local: $!";
    my $old_port = $local->sockport;
    queue_data($peer);
    queue_data($local);
    wait_for_restore();

    for my $socket ($peer, $local) {
        my $option = getsockopt($socket, SOL_SOCKET, SO_KEEPALIVE)
            // die "read keepalive: $!";
        die "keepalive was not restored" unless unpack('i', $option);
    }

    # Read the kernel's addresses again. The objects in memory can cache
    # their old addresses across restore.
    my (undef, $addr) = sockaddr_in(getpeername($peer));
    my $new_host = inet_ntoa($addr);
    die "peer IP did not change" if $new_host eq $host;
    my ($new_port) = sockaddr_in(getsockname($local));
    my ($remote_port) = sockaddr_in(getpeername($other));
    die "local port was not remapped" if $new_port == $old_port || $new_port != $remote_port;
    print "peer $host -> $new_host, local port $old_port -> $new_port\n";

    send_all($peer, 'end');
    expect($peer, 'ack');
    expect($other, $payload);
    send_all($local, 'end');
    expect($other, 'end');
    send_all($other, 'ack');
    expect($local, 'ack');

    die "sidecar socket still connected" if defined syswrite($sidecar, 'stale');
    my $new = connect_to($new_host, 7101);
    send_all($new, 'after');
    expect($new, 'after');
}
alarm 0;
signal_ready('tcp-verified');
sleep while 1;
