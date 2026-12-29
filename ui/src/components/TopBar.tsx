/**
 * TopBar script.
 * Provides implementation and supporting behavior for the project.
 */
import { useEffect, useRef, useState } from "react";  // Imports implementation dependencies
import { ChevronDown, ChevronLeft, ChevronRight, LogOut, Menu, Moon, Sun } from "lucide-react";  // Imports implementation dependencies

interface Props {
  user: string;
  lastOpened: string;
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
}

/**

 * Describe what TopBar function does.

 */

export function TopBar(props: Props) {
  const [accountOpen, setAccountOpen] = useState(false);
  const [viewOpen, setViewOpen] = useState(false);
  const accountRef = useRef<HTMLDivElement>(null);
  const viewRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const close = (event: MouseEvent) => {
      const target = event.target as Node;
      if (!accountRef.current?.contains(target)) setAccountOpen(false);
      if (!viewRef.current?.contains(target)) setViewOpen(false);
    };
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, []);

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
