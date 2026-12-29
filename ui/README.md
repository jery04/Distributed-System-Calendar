# 📌 Web Application

The `ui/` directory contains the React and TypeScript browser application,
Vite development server and proxy, styling, and product screenshots for SD
Calendar. It presents the calendar while keeping a local projection and
retryable command queue in the browser.

## 🧭 Responsibilities

- Register and authenticate a calendar user through the API.
- Render personal and group calendars, custom layers, shared calendars,
  availability, invitations, and event details.
- Create, edit, reply to, cancel, and negotiate calendar events.
- Sign command envelopes with the browser's device key, queue operations
  locally, synchronize incrementally, and fail over across stateless APIs.
- Surface connection state and a diagnostic view of queued and synchronized
  work.

## 📂 Layout

```text
ui/
|-- src/
|   |-- App.tsx                      Session, calendar, and sync orchestration
|   |-- main.tsx                     Browser application entry point
|   |-- components/
|   |   |-- AuthScreen.tsx           Registration and sign-in
|   |   |-- CalendarGrid.tsx         Date and event views
|   |   |-- Sidebar.tsx              Layers, friends, and invitations
|   |   |-- TopBar.tsx               Navigation, status, theme, and account
|   |   |-- EventModal.tsx            Create/edit event forms
|   |   |-- EventDetailModal.tsx      Attendance and meeting actions
|   |   |-- ShareCalendarModal.tsx    Per-recipient sharing permissions
|   |   |-- CreateCalendarModal.tsx   Custom calendar creation
|   |   `-- DistributedInspector.tsx  Outbox and sync diagnostics
|   |-- lib/                          API, crypto, outbox, local projections
|   |-- styles/index.css              Application theme and layout
|   `-- types/protocol.ts             Client protocol and calendar types
|-- ui-screenshots/                   UI reference images
|-- public/                           Static public assets
|-- index.html
|-- package.json                      Scripts and dependencies
|-- package-lock.json
|-- vite.config.ts                    Development/preview API proxy
|-- tsconfig.json
|-- tailwind.config.js
|-- postcss.config.js
`-- README.md
```

## ▶️ Run locally

Use Node.js 18 or later. Start a backend API on ports `8081`–`8083`, then run:

```bash
npm install
npm run dev
```

Open <http://localhost:5173>. The Vite proxy exposes APIs as `/api/1`,
`/api/2`, and `/api/3`. The client retains the last responsive API and tries
the alternatives on connection failures and server errors. A reverse proxy
deployment can provide equivalent same-origin routes or configure
`VITE_API_BASES` at build time.

Build and preview the static application with:

```bash
npm run build
npm run preview
```

For a user-oriented walkthrough with all screenshots, see the
[UI guide](../docs/UI_GUIDE.md). The API contract, outbox behavior, and
consistency boundaries are described in the
[distributed-system architecture](../docs/ARCHITECTURE_REPORT.md).
