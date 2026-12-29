/**
 * TopBar script.
 * Provides implementation and supporting behavior for the project.
 */
import { useEffect, useRef, useState } from "react";  // Imports implementation dependencies
import { ChevronDown, ChevronLeft, ChevronRight, LogOut, Menu, Moon, Search, Sun, User, Users } from "lucide-react";  // Imports implementation dependencies
import type { CalendarShare, GroupEvent } from "../types/protocol";
import { eventSharedCalendarOwner } from "../lib/calendars";

function normalizeSearchText(value: string) {
  return value.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLocaleLowerCase();
}

interface Props {
  user: string;
  lastOpened: string;
  events: GroupEvent[];
  friendUsers: string[];
  calendarShares: CalendarShare[];
  sharedCalendarColors: Record<string, string>;
  view: "Día" | "Semana" | "Mes" | "Año" | "Agenda";
  title: string;
  syncError: string;
  online: boolean;
  theme: "dark" | "light";
  onLogout: () => void;
  onView: (value: "Día" | "Semana" | "Mes" | "Año" | "Agenda") => void;
  onToday: () => void;
  onMove: (direction: -1 | 1) => void;
  onMenu: () => void;
  onTheme: () => void;
  onSelectEvent: (event: GroupEvent) => void;
}

/**

 * Describe what TopBar function does.

 */

export function TopBar(props: Props) {
  const [accountOpen, setAccountOpen] = useState(false);
  const [viewOpen, setViewOpen] = useState(false);
  const [eventSearch, setEventSearch] = useState("");
  const [eventSearchOpen, setEventSearchOpen] = useState(false);
  const accountRef = useRef<HTMLDivElement>(null);
  const viewRef = useRef<HTMLDivElement>(null);
  const eventSearchRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const close = (event: MouseEvent) => {
      const target = event.target as Node;
      if (!accountRef.current?.contains(target)) setAccountOpen(false);
      if (!viewRef.current?.contains(target)) setViewOpen(false);
      if (!eventSearchRef.current?.contains(target)) setEventSearchOpen(false);
    };
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, []);

  const normalizedQuery = normalizeSearchText(eventSearch.trim());
  const matchingEvents = normalizedQuery
    ? props.events.filter((event) =>
        normalizeSearchText(`${event.payload.title ?? ""} ${event.payload.description ?? ""}`)
          .includes(normalizedQuery)
      )
    : [];

  return (
    <header className="topbar">
      <div className="brand-controls">
        <button className="icon-button menu-button" aria-label="Mostrar menú" onClick={props.onMenu}><Menu size={20} /></button>
        <span className="brand-mark"><span>31</span></span>
        <strong>SD Calendar</strong>
      </div>

      <nav className="time-controls">
        <button className="today-pill" onClick={props.onToday}>Hoy</button>
        <button className="icon-button" aria-label="Anterior" onClick={() => props.onMove(-1)}><ChevronLeft size={17} /></button>
        <button className="icon-button" aria-label="Siguiente" onClick={() => props.onMove(1)}><ChevronRight size={17} /></button>
        <strong className="month-title">{props.title}</strong>
      </nav>

      <div className="network-controls">
        <div className="popover-anchor" ref={viewRef}>
          <button className="view-pill" onClick={() => setViewOpen((open) => !open)}>
            <span>{props.view}</span><ChevronDown size={14} />
          </button>
          {viewOpen && <div className="top-popover view-popover">
            {(["Día", "Semana", "Mes", "Año", "Agenda"] as const).map((view) => (
              <button key={view} className={props.view === view ? "selected" : ""} onClick={() => { props.onView(view); setViewOpen(false); }}>{view}</button>
            ))}
          </div>}
        </div>

        <div className="event-search" ref={eventSearchRef}>
          <label className="event-search-field">
            <Search size={16} aria-hidden="true" />
            <input
              type="search"
              aria-label="Buscar eventos por título o descripción"
              placeholder="Buscar eventos"
              value={eventSearch}
              onChange={(event) => setEventSearch(event.target.value)}
              onFocus={() => setEventSearchOpen(true)}
              onKeyDown={(event) => {
                if (event.key === "Escape") setEventSearchOpen(false);
              }}
            />
          </label>
          {eventSearchOpen && normalizedQuery && (
            <div className="event-search-results" role="listbox" aria-label="Resultados de eventos">
              {matchingEvents.length === 0
                ? <div className="event-search-empty">No se encontraron eventos.</div>
                : matchingEvents.map((event) => {
                    const sharedOwner = eventSharedCalendarOwner(
                      event,
                      props.user,
                      props.friendUsers,
                      props.calendarShares
                    );
                    const owner = event.organizer === props.user
                      ? undefined
                      : sharedOwner ?? (props.friendUsers.includes(event.organizer) ? event.organizer : undefined);
                    const ownerColor = owner ? props.sharedCalendarColors[owner] : undefined;
                    return (
                      <button
                        className="event-search-result"
                        key={event.uid}
                        role="option"
                        aria-selected={false}
                        onClick={() => {
                          props.onSelectEvent(event);
                          setEventSearch("");
                          setEventSearchOpen(false);
                        }}
                      >
                        <span className="event-search-copy">
                          <strong>{event.payload.title ?? "Evento sin título"}</strong>
                          <small>{event.payload.description || "Sin descripción"}</small>
                        </span>
                        <span className="event-search-meta">
                          {event.kind === "personal" ? <User size={15} /> : <Users size={15} />}
                          {owner && (
                            <span
                              className="event-search-owner"
                              style={ownerColor ? { color: ownerColor, borderColor: ownerColor } : undefined}
                            >
                              {owner}
                            </span>
                          )}
                        </span>
                      </button>
                    );
                  })}
            </div>
          )}
        </div>

        <div
          className={`network-pill ${props.online ? "" : "offline"}`}
          role="status"
          aria-label={props.online ? "Estado: En línea" : "Estado: Sin conexión"}
          title={props.syncError || undefined}
        >
          <span className="status-dot" />{props.online ? "En línea" : "Sin conexión"}
        </div>

        <button className="icon-button theme-button" aria-label="Cambiar tema" onClick={props.onTheme}>
          {props.theme === "dark" ? <Sun size={18} /> : <Moon size={18} />}
        </button>

        <div className="popover-anchor" ref={accountRef}>
          <button className="user-avatar" aria-label="Cuenta activa" onClick={() => setAccountOpen((open) => !open)}>{props.user[0].toUpperCase()}</button>
          {accountOpen && <div className="top-popover account-popover">
            <div className="account-identity"><span className="user-avatar large">{props.user[0].toUpperCase()}</span><div><strong>{props.user}</strong><small>{props.lastOpened}</small></div></div>
            <button className="popover-action logout-action" onClick={props.onLogout}><LogOut size={15} /> Cerrar sesión</button>
          </div>}
        </div>
      </div>
    </header>
  );
}
