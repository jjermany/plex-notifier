<p align="center">
  <img src="https://github.com/jjermany/plex-notifier/raw/main/media/logo.png" alt="Plex Notifier Logo" width="150"/>
</p>

# 📺 Plex Notifier

Plex Notifier is a lightweight Flask-based web service that monitors your Plex library and emails users when new episodes are available — **but only for shows they’ve already shown interest in** (i.e. fully watched at least one episode).

Built with Docker, designed for Unraid, and powered by Tautulli or Tracearr.

---

## ✨ Features

- ✅ Sends **personalized email notifications** for new episodes
- ✅ Automatically detects user interest via Tautulli or cross-platform Tracearr watch history
- ✅ Fully responsive **Web UI** for configuring:
  - Plex, Tautulli, and Tracearr credentials
  - Email (SMTP) settings
  - Notification interval
- ✅ Users can unsubscribe globally or per-show (Beta)
- 🔐 Optional admin login screen for admin access
- 📄 Per-user logs stored locally for review (Beta)
- ♻️ Skips duplicate notifications against the complete notification ledger
- 🐳 Runs cleanly in Docker with Unraid support

---

## 🧰 Requirements

- A running **Plex** Media Server
- A **Tautulli** instance connected to Plex, or **Tracearr** connected to your media servers
- SMTP credentials (Gmail, Mailgun, etc.)
- Docker (or Unraid)

---

## 🚀 Getting Started

### Docker CLI
```bash
# Run this once and keep the result: you need the same key every time.
openssl rand -hex 32

docker run -d \
  --name plex-notifier \
  --net=host \
  -v /mnt/cache/appdata/plex-notifier:/app/instance \
  -e TZ=America/Chicago \
  -e SECRET_KEY=paste-the-key-from-above \
  -e WEBUI_USER=admin \
  -e WEBUI_PASS=changeme \
  ghcr.io/jjermany/plex-notifier:latest
```

> Replace the env values as needed. The container runs on port **5000**.

---

### Unraid Setup

1. Go to the **Apps** tab (Community Applications).
2. Search for **plex-notifier** and install it.
3. Configure your settings in the WebUI (`http://[Unraid IP]:5000`).

---

## 🔒 Authentication

The admin login screen is optional but recommended.
Set the following environment variables to enable the login form:

```env
WEBUI_USER=yourusername
WEBUI_PASS=yourpassword
```

When set, the Web UI redirects to a login page at `/login`, and a session cookie is used after successful sign-in.
The `WEBUI_USER` and `WEBUI_PASS` values are the exact credentials users must enter on the login form.

---

## 🔑 Saved Credentials

Your Plex token, Tautulli and Tracearr API keys, and email password are encrypted in the
database with a key made from `SECRET_KEY`. Credentials saved by an older version are
encrypted the first time this version starts.

- **Keep `SECRET_KEY` the same.** If it changes, those four settings show as blank. Set the
  old value back, or enter them again in Settings.
- Going back to an older version means entering them again too, because it can't read the
  encrypted values.
- Anyone who has both the database and `SECRET_KEY` can read them, so don't share the two
  together.

---

## 📬 Email Configuration

The following SMTP fields are required and configured via the Web UI:

- SMTP Host
- SMTP Port
- SMTP Username
- SMTP Password
- From Address (email)
- Base URL (used in unsubscribe links)

---

## 📝 Subscription Management

Each email includes a secure unsubscribe link:
- **Global opt-out**: stop all future notifications
- **Per-show opt-out**: stop notifications for specific shows only

You can review and manage preferences directly in the Web UI after clicking the unsubscribe link.

---

## 📦 Data & Logs

- All settings and user preferences are saved in:
  ```
  /app/instance/config.sqlite3
  ```
- Each user also gets a personal log file:
  ```
  /app/instance/logs/[user]-notification.log
  ```

---

## 🧪 Development

Want to help or test features?

```bash
git clone https://github.com/jjermany/plex-notifier.git
cd plex-notifier
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
flask run
```

You can also use Docker Compose for local dev (optional).

---

## 🙌 Contributing

Pull requests welcome! Please:
- Follow existing coding patterns
- Keep logging clean and minimal
- Add clear commit messages

---

## 🛠️ Roadmap

- ✅ Per-show opt-out
- ✅ Web UI settings panel
- ⏳ Discord/Pushbullet support (future)
- ⏳ Plex token auto-refresh (if needed)

---

## 📘 License

MIT License. See [LICENSE](LICENSE) for details.

---

## 🛠 Web UI Configuration Guide

After starting the container, navigate to the Web UI (e.g. `http://localhost:5000`) and fill in the following fields:

### 📺 Plex & Watch History
| Field | Example | Description |
|-------|---------|-------------|
| **Plex URL** | `http://localhost:32400` | URL to your Plex server. Use `http://[LAN IP]:32400` if running separately. |
| **Plex Token** | `xxxxx` | Get your token from: [Plex Token Guide](https://support.plex.tv/articles/204059436-finding-an-authentication-token-x-plex-token/) |
| **Watch History Source** | `Tracearr` | Select Tautulli or Tracearr. |
| **Tautulli URL** | `http://localhost:8181` | URL to your Tautulli instance (must be reachable by this container). |
| **Tautulli API Key** | `xxxxxxxx` | Found under Tautulli Settings → Web Interface → API. |
| **Tracearr URL** | `http://localhost:3000` | URL to Tracearr. Do not include `/api/v1/public`; the notifier adds it. |
| **Tracearr Public API Key** | `trr_pub_...` | Generate an API key in Tracearr Settings. |

When Tracearr is selected, Plex still supplies recipient email addresses. Plex usernames
must match the corresponding Tracearr identity username or display name. If the same person
watches on Plex and Jellyfin/Emby, merge those server accounts into one Tracearr identity so
all of their history contributes to notification eligibility.

Switching from Tautulli to Tracearr does not reset notification history. Previously sent
episodes remain in the notifier database and are checked before email delivery, including
alerts older than the former 200-entry cache window.

Notification reconciliation checks each show once at startup and daily. Shows that disappear
from Plex are marked missing and produce one warning when that state changes. After seven days
they are marked removed; notification history is retained so a library removal or watch-history
provider change cannot cause duplicate alerts.

The settings page is divided into collapsible sections. In **Watch History**, use
**Verify Watch History Connection** before **Save Watch History Settings** becomes
available. Changing the provider, URL, or key requires another successful verification.
Plex, email, and polling changes use the independent **Save General Settings** action.

### 📧 Email Settings
| Field | Example | Description |
|-------|---------|-------------|
| **SMTP Host** | `smtp.gmail.com` | Your email provider’s SMTP server. |
| **SMTP Port** | `587` | Common ports: `587` (TLS), `465` (SSL). |
| **SMTP Username** | `your.email@gmail.com` | The email address you’ll send from. |
| **SMTP Password** | `xxxxxxxx` | App-specific password (for Gmail/Mailgun/etc). |
| **From Address** | `notifier@example.com` | The email address shown to recipients. |
| **Base URL** | `http://notifier.example.com` | Publicly accessible URL to your notifier app. Usually this is a domain or tunnel (e.g. Cloudflare Tunnel, NGINX Proxy Manager) pointing to your app’s port. This is used for unsubscribe links. |

### ⏱️ Polling Interval
| Field | Example | Description |
|-------|---------|-------------|
| **Notify Interval** | `30` | How often (in minutes) to check for new Plex episodes. Default is 30. |

### 🧪 Testing
- Use the **"Send Test Email"** form to verify SMTP settings.
- Use **"Run Now (last 24h)"** to manually trigger a check for new episodes.

## ☕ Support

If you find Plex Notifier helpful, consider supporting the project:

[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20Me%20a%20Coffee-%23FFDD00?style=for-the-badge&logo=buy-me-a-coffee&logoColor=black)](https://buymeacoffee.com/jermcee)
