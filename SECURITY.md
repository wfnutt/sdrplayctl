# Security Policy

## Supported versions

Only the latest release gets security fixes.

## Reporting a vulnerability

Please report privately via:
https://github.com/wfnutt/sdrplayctl/security/advisories/new

This is a solo, part-time hobby project for amateur radio. The intent is to deal
with most reports within one week. If a problem cannot be fixed quickly, the
affected feature may be disabled in the meantime.

## What to expect of it

sdrplayctl is meant for one machine, behind a firewall, that also runs FLRig and
SDRconnect. It opens no listening ports: it connects to both of them.

Neither connection is encrypted or authenticated. Anyone who can reach FLRig's
port can move the radio without needing sdrplayctl, and anyone who can
impersonate SDRconnect can move it through sdrplayctl. So keep both on
127.0.0.1 or a network you trust.

A way to make sdrplayctl do any of these is worth reporting:

- move the radio out of band while `allow_out_of_band` is false
- move the radio at all while `follow_sdrconnect_vfo` is false
- run code, or read or write files it should not
