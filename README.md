# sdrplayctl

Keeps [SDRconnect](https://www.sdrplay.com/sdrconnect/) and an
FLRig-controlled radio on the same frequency, so that an SDRplay receiver can
act as a panadapter for the radio.

- SDRconnect follows the radio's VFO and mode.
- Retuning in SDRconnect, for example by clicking the waterfall, moves the radio.
- If the radio goes away and comes back, the two are brought together again.

```
radio <-> FLRig <-> sdrplayctl <-> SDRconnect
```

> **This program can move your radio.** By default, retuning in SDRconnect
> retunes the radio, if the new frequency is in a **UK** amateur band. The check
> looks only at the dial frequency, not at the mode or your licence, so staying
> within the band edges and your licence is up to you. Set
> `follow_sdrconnect_vfo = false` and it never moves the radio.

## Status

Written for one station and shared in case it is useful to others. Linux only.

- The handling of SDRconnect's band buttons was worked out against
  SDRconnect 1.0.8. Other versions may behave differently.
- Following in both directions has been used with a real radio.
- **Known limitation:** switching the radio off while FLRig is running is not
  noticed, because FLRig goes on reporting the radio as connected. Retuning
  SDRconnect meanwhile does not carry over: when the radio comes back,
  SDRconnect jumps to the radio's frequency. Seen with a TS-590SG.
- Recovering after FLRig itself has been away has only been tested against a
  simulated FLRig.

## Requirements

- FLRig, controlling the radio, with its XML-RPC server enabled.
- SDRconnect 1.0.6 or newer, with its WebSocket server enabled in Preferences, a
  device selected and the stream started.

## Installing

Install the `.deb` from the
[Releases](https://github.com/wfnutt/sdrplayctl/releases) page, then start it as
a user service:

```
$ sudo apt install ./sdrplayctl_*.deb
$ systemctl --user daemon-reload
$ systemctl --user enable --now sdrplayctl
$ journalctl --user -u sdrplayctl -f
```

## Configuring

The defaults suit FLRig and SDRconnect running on the same machine. To change
anything:

```
$ mkdir -p ~/.config/sdrplayctl
$ cp /usr/share/sdrplayctl/example.toml ~/.config/sdrplayctl/config.toml
```

Every setting is explained in [config/example.toml](config/example.toml).

Outside the UK, either edit `AMATEUR_BANDS_HZ` in `src/band_limits.rs` and
rebuild, or set `allow_out_of_band = true` to turn the check off.

## Building from source

With `rustup`, the right toolchain is chosen by `rust-toolchain.toml`.

```
$ make ci                   # everything CI checks; needs cargo-audit and cargo-deny
$ cargo install cargo-deb   # once
$ make deb
```

## Licence

[MIT](LICENSE). Not affiliated with SDRplay or FLRig.
