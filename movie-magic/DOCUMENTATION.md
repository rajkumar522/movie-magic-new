# Movie Magic: Smart Movie Ticket Booking System — Complete Project Documentation

## 1. Project Overview
**Movie Magic** is a full-stack, responsive movie ticket booking web application built with **Python Flask**, **HTML/CSS/JavaScript**, and **AWS Cloud Services (Boto3)** including **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and **Amazon EC2**.

### Key Modules & Features
- **User Authentication & Profile**: Signup, Login, Email & Password hashing (`werkzeug.security`), Forgot Password flow with SNS notification/token, and Profile management.
- **Discovery & Home Page**: Movie Magic branding, live search bar, city/location selector, Trending/Latest/Recommended carousels, language & genre filters, featuring Telugu cinema releases (*Vrushakarma*, *Idupu Kayitham*, *Aakasamlo Oka Tara*, *Alias Rukmini*) and Telugu-dubbed blockbusters (*Avengers: Doomsday*, *Ramayana*).
- **Movie Details**: Poster, synopsis, genre, language, duration, release date, rating, interactive trailer modal, and direct ticket booking.
- **Theatre & Showtime Selection**: City-filtered theatres, screen details, available showtimes, and tiered Silver/Gold/Platinum pricing.
- **Interactive Cinema Seat Selection**:
  - Seat Categories: **Silver**, **Gold**, **Platinum**
  - Seat Status Colors: **Green** (Available), **Red** (Selected), **Grey** (Already Booked)
  - Real-time availability check and **atomic duplicate-booking prevention** (DynamoDB `ConditionExpression` / TransactWriteItems + local thread lock).
- **Booking & Demo Payment**: Breakdown of ticket subtotal, convenience fee, and total amount. Uses a **Test / Demo Payment Mode** (no real card numbers collected).
- **Digital Ticket & QR Code**: Unique Booking ID (`MM-YYYY-XXXXXX`), scannable QR code, printable & downloadable HTML/PNG ticket.
- **My Bookings**: Upcoming & previous bookings, ticket viewing, and rule-based cancellation (allowed up to 2 hours before showtime, automatically releasing seats).
- **Admin Dashboard (RBAC Protected)**: Separate admin login (`/admin/login`), movie CRUD with poster upload (stored as Base64 data URI — no `static/` folder required), theatre & screen management, showtime & pricing management, user directory, booking analytics, and seat maintenance blocking.

---

## 2. Folder Structure
This project strictly follows a clean two-layer layout without any `static/` directory:

```text
movie-magic/
├── app.py                   # Complete Flask backend, Boto3 AWS integration, RBAC & local fallback
├── requirements.txt         # Python dependencies (Flask, Boto3, Gunicorn, Werkzeug)
├── iam_policy.json          # Least-privilege AWS IAM policy for EC2 -> DynamoDB & SNS
├── DOCUMENTATION.md         # Complete project, database, and AWS deployment documentation
└── templates/               # All HTML, embedded CSS, and embedded JavaScript
    ├── base.html            # Shared dark-cinema layout, navbar, location selector, toast & styles
    ├── index.html           # Home page (hero, search, filters, trending/latest/recommended)
    ├── auth.html            # Login, Signup, Forgot Password, and User Profile views
    ├── movie_detail.html    # Movie details, trailer modal, and Book Tickets CTA
    ├── theatres.html        # Theatre, screen, showtime, and price tier selection
    ├── seats.html           # Interactive Silver/Gold/Platinum seat map (Green/Red/Grey)
    ├── payment.html         # Booking summary, convenience fee, and Demo Payment checkout
    ├── ticket.html          # Digital ticket with QR code, print & download options
    ├── my_bookings.html     # Upcoming & previous bookings with rule-based cancellation
    ├── admin_login.html     # Separate Administrator login page
    └── admin_dashboard.html # Full Admin Console (Movies, Theatres, Shows, Seats, Users, Stats)
```

---

## 3. DynamoDB Database Design (9 Tables)

Movie Magic uses **9 purpose-built DynamoDB tables** connected via `boto3` in `app.py`.

### Table Summary & Keys

| # | Table Name | Partition Key (PK) | Sort Key (SK) | Global Secondary Index (GSI) | Purpose & Relationships |
|---|---|---|---|---|---|
| 1 | `MovieMagic_Users` | `user_id` (S) | — | `email-index` (`email` S) | Registered users & admins (`role`: `user`/`admin`, password hash, city) |
| 2 | `MovieMagic_Movies` | `movie_id` (S) | — | — | Movie catalog (title, genre, language, section, poster data/URL, trailer) |
| 3 | `MovieMagic_Theatres` | `theatre_id` (S) | — | `city-index` (`city` S) | Cinema venues (name, city, address) |
| 4 | `MovieMagic_Screens` | `screen_id` (S) | — | `theatre_id-index` (`theatre_id` S) | Screens linked to `MovieMagic_Theatres` via `theatre_id` |
| 5 | `MovieMagic_Shows` | `show_id` (S) | — | `movie_id-index` (`movie_id` S) | Showtimes linking `movie_id`, `theatre_id`, `screen_id` + Silver/Gold/Platinum prices |
| 6 | `MovieMagic_Seats` | `show_id` (S) | `seat_id` (S) | — | Per-show seat inventory (`AVAILABLE`, `BOOKED`, `BLOCKED`), category, price, `booking_id` |
| 7 | `MovieMagic_Bookings` | `booking_id` (S) | — | `user_id-index` (`user_id` S) | Booking header linking `user_id`, `show_id`, status, amounts, QR payload |
| 8 | `MovieMagic_BookingSeats` | `booking_id` (S) | `seat_id` (S) | — | Junction table mapping each `booking_id` to booked `seat_id`s & prices |
| 9 | `MovieMagic_Payments` | `payment_id` (S) | — | `booking_id-index` (`booking_id` S) | Demo payment transactions (`DEMO_SUCCESS`, `REFUNDED`), method, amount |

### Entity Relationships
- **Theatres (1) -> (N) Screens**: `MovieMagic_Screens.theatre_id` references `MovieMagic_Theatres.theatre_id`.
- **Movies (1) -> (N) Shows** & **Screens (1) -> (N) Shows**: `MovieMagic_Shows` links `movie_id`, `theatre_id`, and `screen_id`.
- **Shows (1) -> (N) Seats**: `MovieMagic_Seats` stores one item per `(show_id, seat_id)` so seat locking is isolated per showtime.
- **Users (1) -> (N) Bookings**: `MovieMagic_Bookings.user_id` references `MovieMagic_Users.user_id`.
- **Bookings (1) -> (N) Booking_Seats**: `MovieMagic_BookingSeats` maps booked seats to `booking_id`.
- **Bookings (1) -> (1) Payments**: `MovieMagic_Payments.booking_id` references `MovieMagic_Bookings.booking_id`.

### Duplicate Booking Prevention (Concurrency Control)
When a user confirms booking in `app.py` (with `USE_AWS=true`), DynamoDB executes **`transact_write_items`** where each seat update in `MovieMagic_Seats` enforces:
```text
ConditionExpression: "#st = :available AND attribute_not_exists(booking_id)"
```
If two users select the same seat concurrently, the first transaction succeeds and the second fails atomically with `TransactionCanceledException`, returning a clear conflict message without double-booking.

---

## 4. Manual DynamoDB Table Creation Instructions (AWS Console)

Follow these exact steps in the **AWS Management Console**:

1. Sign in to AWS Console and navigate to **DynamoDB** -> **Tables** -> **Create table**.
2. Choose **On-demand** capacity mode (recommended for beginners to avoid unexpected provisioned throughput costs) and create each of the 9 tables below:

1. **`MovieMagic_Users`**
   - Partition key: `user_id` (String)
   - After creation, open **Indexes** tab -> **Create index**: Partition key `email` (String), Index name: `email-index`.
2. **`MovieMagic_Movies`**
   - Partition key: `movie_id` (String)
3. **`MovieMagic_Theatres`**
   - Partition key: `theatre_id` (String)
   - Optional GSI: `city-index` with Partition key `city` (String).
4. **`MovieMagic_Screens`**
   - Partition key: `screen_id` (String)
   - Optional GSI: `theatre_id-index` with Partition key `theatre_id` (String).
5. **`MovieMagic_Shows`**
   - Partition key: `show_id` (String)
   - Optional GSI: `movie_id-index` with Partition key `movie_id` (String).
6. **`MovieMagic_Seats`**
   - Partition key: `show_id` (String)
   - Sort key: `seat_id` (String)
7. **`MovieMagic_Bookings`**
   - Partition key: `booking_id` (String)
   - After creation, open **Indexes** -> **Create index**: Partition key `user_id` (String), Index name: `user_id-index`.
8. **`MovieMagic_BookingSeats`**
   - Partition key: `booking_id` (String)
   - Sort key: `seat_id` (String)
9. **`MovieMagic_Payments`**
   - Partition key: `payment_id` (String)
   - Optional GSI: `booking_id-index` with Partition key `booking_id` (String).

*(Tip: `app.py` also includes a helper `/admin` or startup check that logs table connectivity and automatically seeds sample movies, theatres, screens, shows, seats, and a demo admin/user account if the tables are empty.)*

---

## 5. AWS SNS & IAM Setup

### A. Amazon SNS Setup
1. Open **Amazon SNS** in AWS Console -> **Topics** -> **Create topic**.
2. Select **Standard**, name it `MovieMagic-Notifications`, and click **Create topic**.
3. Copy the **Topic ARN** (e.g., `arn:aws:sns:ap-south-1:123456789012:MovieMagic-Notifications`).
4. Click **Create subscription** -> Protocol: **Email** (or **SMS**) -> Enter your email/phone -> Confirm the subscription email.
5. Set `SNS_TOPIC_ARN` in your environment variables before starting `app.py`.

### B. AWS IAM Role Setup (Recommended for EC2 — No Hardcoded Keys)
1. Open **IAM** -> **Policies** -> **Create policy** -> **JSON**.
2. Paste the contents of `iam_policy.json` from this repository and name it `MovieMagicAppPolicy`.
3. Go to **IAM** -> **Roles** -> **Create role** -> **AWS service** -> **EC2**.
4. Attach `MovieMagicAppPolicy` and name the role `MovieMagicEC2Role`.
5. Attach `MovieMagicEC2Role` to your EC2 instance (Actions -> Security -> Modify IAM role).

---

## 6. Amazon EC2 Deployment Guide

1. **Launch EC2 Instance**:
   - AMI: Ubuntu Server 24.04 LTS or Amazon Linux 2023 (`t3.micro` or `t2.micro`).
   - Security Group inbound rules: Allow **SSH (22)** from your IP, **HTTP (80)** and **HTTPS (443)** from `0.0.0.0/0` (plus **5000** if testing directly without Nginx).
   - Attach IAM Role: `MovieMagicEC2Role`.

2. **Install Python & Project Dependencies on EC2**:
   ```bash
   sudo apt update && sudo apt install -y python3-pip python3-venv nginx
   git clone <your-repo-url> movie-magic
   cd movie-magic
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

3. **Configure Environment Variables**:
   ```bash
   export USE_AWS=true
   export AWS_REGION=ap-south-1
   export SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:YOUR_ACCOUNT_ID:MovieMagic-Notifications
   export SECRET_KEY="change-this-to-a-strong-random-secret"
   export PORT=5000
   ```

4. **Run with Gunicorn**:
   ```bash
   gunicorn --bind 0.0.0.0:5000 --workers 3 --threads 4 app:app
   ```

5. **Optional Nginx Reverse Proxy (`/etc/nginx/sites-available/moviemagic`)**:
   ```nginx
   server {
       listen 80;
       server_name _;
       location / {
           proxy_pass http://127.0.0.1:5000;
           proxy_set_header Host $host;
           proxy_set_header X-Real-IP $remote_addr;
       }
   }
   ```

---

## 7. Running Locally (Zero-Config Demo Mode)

By default (`USE_AWS=false`), `app.py` runs seamlessly with an automatic local JSON persistence store (`moviemagic_local_db.json`) that mirrors the exact 9-table schema, while keeping all Boto3 DynamoDB & SNS code paths ready to enable with `USE_AWS=true`.

```bash
pip install -r requirements.txt
python app.py
```
Open `http://127.0.0.1:5000` in your browser!

### Demo Accounts (Seeded Automatically)
- **User Account**: `user@moviemagic.com` / `User@123`
- **Admin Account**: `admin@moviemagic.com` / `Admin@123` (via `/admin/login`)

> **Disclaimer**: Payment processing in Movie Magic operates strictly in **Test / Demo Mode**. Do not enter real credit/debit card details.
