# Movie Magic — Cloud-Native Movie Booking & Cinema Management Platform

A complete, production-ready full-stack cinema ticketing application built with **Python Flask**, **Boto3**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles & Instance Profiles**, and **Amazon EC2**, styled with a dark luxury cinema UI and backed by a seamless persistent **Local Demo Mode** for offline development.

---

## 1. Project Overview

**Movie Magic** delivers an end-to-end movie discovery, theatre showtime browsing, live interactive seat selection, gourmet snack pre-ordering, promo code validation, digital e-ticket generation (with QR code & `.ics` calendar export), cancellation/refund automation, audience reviews, watchlist reminders, and a full **Admin Studio** for managing movies, theatres, shows, bookings, and SNS notifications.

## 2. Problem Statement

*(Note: The prompt template left the Problem Statement field as a placeholder, so the following domain-aligned problem statement was formulated specifically for **Movie Magic**.)*

Movie-goers struggle with fragmented showtime discovery, unclear seat availability across formats (IMAX, 4DX, Dolby Atmos, 2D), double-booking conflicts, and delayed ticket confirmations. Cinema operators lack a unified, secure, cloud-native system to schedule multi-screen shows, track real-time seat inventory, manage bookings/cancellations, and automate customer notifications. **Movie Magic** solves this by combining a responsive web platform with Amazon DynamoDB for scalable persistence, Amazon SNS for event-driven alerts, AWS IAM Roles for zero-key EC2 security, and Amazon EC2 for cloud hosting.

## 3. Key Features

- **Customer Experience**
  - Cinematic featured spotlight carousel & live search/filters (genre, language, format, sort).
  - City-aware showtime discovery across Mumbai, Bengaluru, and Delhi partner multiplexes.
  - Movie details page with backdrop, cast/crew, trailer preview modal, date selector pills, format filter chips, and verified audience reviews & ratings.
  - Interactive curved-screen seat map with tiered pricing (**Platinum Recliner**, **Gold Prime**, **Silver Standard**) and double-booking protection.
  - Optional snack add-on combos + promo codes (`MAGIC10`, `WEEKEND20`, `FIRSTSHOW`).
  - Printable digital **E-Ticket** with deterministic SVG QR code, booking code lookup, `.ics` calendar download, SNS resend button, and cancellation with 85% refund calculation.
  - Personal **Watchlist**, **Coming Soon SNS Release Reminders**, and **SNS Alerts Inbox**.
- **Admin Studio (`/admin`)**
  - Box office KPI cards, occupancy rate, revenue-by-movie breakdown chart, and AWS/Demo diagnostics.
  - Full CRUD for **Movies**, **Theatres**, and **Shows** (cancelling a show auto-cancels affected bookings and dispatches SNS refund alerts).
  - Bookings management table & **SNS Broadcast Console** for announcements.
- **Dual Runtime Modes**
  - **AWS Cloud Mode:** Amazon DynamoDB + Amazon SNS authenticated exclusively via Boto3's default credential provider chain (EC2 IAM Instance Profile).
  - **Local Demo Mode:** Persistent JSON database (`instance/demo_data.json`) with thread-safe atomic writes and local SNS notification simulation.

## 4. Technology Stack

- **Backend:** Python 3.10+, Flask, Werkzeug, Gunicorn
- **AWS SDK:** Boto3 & Botocore
- **Frontend:** HTML5, CSS3 (custom dark luxury cinema design system), Vanilla JavaScript
- **Cloud Database:** Amazon DynamoDB (7 purpose-built tables with GSIs, `PAY_PER_REQUEST`)
- **Cloud Hosting:** Amazon EC2 (Linux + systemd + Nginx/Gunicorn)
- **Access Management:** AWS IAM Roles & EC2 Instance Profiles (least privilege)
- **Notifications:** Amazon SNS

## 5. Project Folder Structure

```text
moviemagic/
├── app.py                        # Complete single-file Flask backend (routes, APIs, DynamoDB, SNS, Local mode)
├── requirements.txt              # Python dependencies
├── .gitignore                    # Excludes .venv, .env, __pycache__, temp files
├── .env.example                  # Non-secret environment configuration template
├── README.md                     # Architecture, DynamoDB, IAM, SNS & EC2 deployment guide
├── deploy/
│   ├── iam-policy.json           # Least-privilege IAM policy for EC2 Instance Profile
│   └── create_aws_resources.sh   # AWS CLI provisioning script (DynamoDB tables + SNS topic)
├── templates/
│   ├── base.html                 # Shared navigation, city selector, mode pill, notifications, footer
│   ├── index.html                # Hero carousel, filters, Now Showing, Coming Soon, Theatres preview
│   ├── movie_detail.html         # Backdrop hero, showtimes by date/theatre, trailer modal, reviews
│   ├── theatres.html             # Partner cinema directory & amenity filters
│   ├── booking.html              # Interactive seat map, snack add-ons, promo codes, checkout
│   ├── ticket.html               # Printable e-ticket stub, SVG QR code, .ics download, cancel/refund
│   ├── bookings.html             # My Bookings, Watchlist & SNS Notifications vault (+ guest lookup)
│   ├── auth.html                 # Sign In / Create Account (+ local demo quick-fill)
│   ├── admin.html                # Admin Studio (KPIs, CRUD, Bookings, SNS console, AWS diagnostics)
│   └── error.html                # Friendly 403/404/500 pages
├── static/
│   ├── css/
│   │   └── style.css             # Responsive luxury cinema theme
│   ├── js/
│   │   └── script.js             # Shared API helpers, toasts, modals, QR SVG generator
│   └── images/
│       ├── hero_cinema.jpg       # Featured IMAX cinema hero backdrop
│       └── poster_*.jpg          # 8 bespoke high-resolution movie posters
└── instance/
    └── demo_data.json            # Persistent Local Demo Mode database (auto-created on first run)
```

## 6. Application Architecture

```text
Browser (HTML5 / CSS3 / JS)
        │  REST JSON + Server-Rendered Jinja2 Templates
        ▼
Amazon EC2 (Gunicorn + Flask app.py)
        │  IAM Instance Profile (Zero hardcoded AWS keys!)
        ├──► Amazon DynamoDB (7 tables: Movies, Theatres, Shows, Bookings, Users, Reviews, Notifications)
        └──► Amazon SNS (Booking confirmations, cancellations, release reminders, admin broadcasts)

[Offline / Local Development]
app.py ──► instance/demo_data.json (Atomic RLock writes) + Local SNS Simulation Log
```

## 7. DynamoDB Table Design

| Table Name (Env Var) | Partition Key | Sort Key | Global Secondary Indexes (GSIs) | Purpose |
| --- | --- | --- | --- | --- |
| `MovieMagic_Movies` (`MOVIES_TABLE`) | `movie_id` (S) | — | — | Movies catalog, formats, ratings, status |
| `MovieMagic_Theatres` (`THEATRES_TABLE`) | `theatre_id` (S) | — | — | Theatres, cities, amenities, screen seat maps |
| `MovieMagic_Shows` (`SHOWS_TABLE`) | `show_id` (S) | — | `movie_id-start_time-index`, `theatre_id-show_date-index` | Showtimes, tier prices, `booked_seats` (atomic conditional lock) |
| `MovieMagic_Bookings` (`BOOKINGS_TABLE`) | `booking_id` (S) | — | `user_id-created_at-index` | Reservations, snacks, promo discounts, refunds |
| `MovieMagic_Users` (`USERS_TABLE`) | `user_id` (S) | — | `email-index` | User accounts (PBKDF2 hashed passwords), watchlist, reminders |
| `MovieMagic_Reviews` (`REVIEWS_TABLE`) | `movie_id` (S) | `review_id` (S) | — | Verified & audience ratings/reviews |
| `MovieMagic_Notifications` (`NOTIFICATIONS_TABLE`) | `notification_id` (S) | — | — | SNS delivery / simulation audit log |

To provision all 7 tables + GSIs + the SNS topic automatically using AWS CLI:

```bash
chmod +x deploy/create_aws_resources.sh
AWS_REGION=ap-south-1 ./deploy/create_aws_resources.sh
```

## 8. IAM Role and Permission Requirements

1. Open **AWS IAM → Roles → Create role → AWS service → EC2**.
2. Attach a custom policy using [deploy/iam-policy.json](deploy/iam-policy.json) (replace `REGION` and `ACCOUNT_ID` with your values).
3. Attach the IAM Role as the **Instance Profile** on your EC2 instance.
4. Never store `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in code, `.env`, or frontend files. Boto3 automatically uses EC2 IMDSv2 temporary credentials.

## 9. SNS Topic Configuration

1. Create a standard SNS topic named `movie-magic-notifications` (handled by `deploy/create_aws_resources.sh`).
2. Subscribe an email or SMS endpoint and confirm the subscription:
   ```bash
   aws sns subscribe \
     --topic-arn "arn:aws:sns:ap-south-1:ACCOUNT_ID:movie-magic-notifications" \
     --protocol email \
     --notification-endpoint your-email@example.com \
     --region ap-south-1
   ```
3. Set `SNS_TOPIC_ARN` in the EC2 environment.

**SNS Events Emitted:** `BOOKING_CONFIRMED`, `BOOKING_CANCELLED`, `MOVIE_ADDED`, `SHOW_CANCELLED`, `COMING_SOON_REMINDER`, `WELCOME_ACCOUNT`, `ADMIN_ANNOUNCEMENT`.

## 10. Local Installation Instructions

```powershell
# 1. Create virtual environment
python -m venv .venv

# 2. Activate (Windows PowerShell)
.\.venv\Scripts\Activate.ps1

# 3. Install dependencies
pip install -r requirements.txt
```

*(On Linux/macOS: `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`)*

## 11. How to Run the Application

```powershell
python app.py
```

Open `http://127.0.0.1:5000`. In **Local Demo Mode**, realistic data is seeded automatically into `instance/demo_data.json` and persists across restarts.

**Seeded Local Demo Accounts:**
- **Customer:** `demo@moviemagic.local` / `Demo@123`
- **Admin:** `admin@moviemagic.local` / `Admin@123`

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** or **Ubuntu 22.04/24.04** `t3.small` (or `t2.micro`) EC2 instance.
2. Security Group inbound rules: allow **SSH (22)** from your IP and **HTTP (80)** / **TCP 5000** (if testing directly).
3. Attach the IAM Instance Profile from Section 8.
4. Copy the project onto EC2 (e.g. `/opt/moviemagic`), create `.venv`, and install requirements:
   ```bash
   sudo dnf install -y python3 python3-pip  # or apt install -y python3-venv python3-pip
   cd /opt/moviemagic
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. Create `/opt/moviemagic/.env` from `.env.example` (non-secret values only):
   ```ini
   APP_MODE=aws
   AWS_REGION=ap-south-1
   SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:ACCOUNT_ID:movie-magic-notifications
   SECRET_KEY=<generated-random-hex-secret>
   PORT=5000
   ```
6. Run with Gunicorn (recommended via systemd):
   ```bash
   gunicorn -w 3 -b 0.0.0.0:5000 app:app
   ```

## 13. Environment Variable Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `APP_MODE` | `auto` | `auto`, `aws`, or `local` |
| `AWS_REGION` | `ap-south-1` | Region for DynamoDB and SNS |
| `SNS_TOPIC_ARN` | *(empty)* | Amazon SNS topic ARN (enables real publish in AWS mode) |
| `MOVIES_TABLE` | `MovieMagic_Movies` | DynamoDB table for movies |
| `THEATRES_TABLE` | `MovieMagic_Theatres` | DynamoDB table for theatres |
| `SHOWS_TABLE` | `MovieMagic_Shows` | DynamoDB table for shows & seat inventory |
| `BOOKINGS_TABLE` | `MovieMagic_Bookings` | DynamoDB table for ticket bookings |
| `USERS_TABLE` | `MovieMagic_Users` | DynamoDB table for user accounts |
| `REVIEWS_TABLE` | `MovieMagic_Reviews` | DynamoDB table for movie reviews |
| `NOTIFICATIONS_TABLE` | `MovieMagic_Notifications` | DynamoDB table for SNS notification log |
| `SECRET_KEY` | *(random runtime)* | Flask session signing key |
| `HOST` / `PORT` | `127.0.0.1` / `5000` | Server bind address and port |

## 14. Testing Instructions

- **Health Check:** `GET http://127.0.0.1:5000/api/health`
- **Core Workflows:** Browse & filter movies → Open movie details → Select date/showtime → Pick Platinum/Gold/Silver seats + snacks + promo code (`MAGIC10`) → Confirm booking → Verify QR e-ticket & `.ics` download → Cancel booking & verify seats release + 85% refund + SNS cancellation alert → Sign in as Admin (`admin@moviemagic.local`) → Create/edit/delete movie, schedule show, broadcast SNS alert → Restart server and verify records persist in `instance/demo_data.json`.
