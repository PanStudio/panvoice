# PanVoice

**Call your coding agent from your phone. Panos answers.**

PanVoice puts a PanCode session on the phone. Open the PanVoice app on your
phone over your tailnet. When Panos needs a decision or judges something worth
your attention, your phone buzzes. Tap **Call** to talk it through, **Reply**
to text from a meeting, or **Approve** to unblock it in one tap.

Everything runs at home. Speech is recognized and spoken on your own hardware
by default. A cloud voice engine is an opt-in setting.

PanVoice is a companion to [PanCode](https://github.com/PanStudio/pancode).
Other coding agents get lines of their own later.

## Status

Pre-release. What works today:

```bash
uv tool install git+https://github.com/PanStudio/panvoice
panvoice install
# open https://<machine>.<tailnet>.ts.net on your phone
```

`panvoice install` writes the daemon environment file and systemd user unit,
checks local prerequisites, starts the service, and exposes it over Tailscale
Serve.

`panvoice text` opens a text thread on a session's line from your terminal.
In the PanCode session, run `/attach pair` first: that is how a session
becomes callable, and `/attach off` hangs up every line.

On the line, plain text steers the running turn or starts a new one. `/yes`
and `/no` answer the approval on screen. A spoken yes answers routine
approvals (read, write, execute, dispatch); destructive and system changes
always wait for a tap.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
