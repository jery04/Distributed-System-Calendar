/**
 * Sidebar script.
 * Provides implementation and supporting behavior for the project.
 */
import { useEffect, useRef, useState } from "react";  // Imports implementation dependencies
import type { CSSProperties } from "react";  // Imports implementation dependencies
import { CalendarDays, Check, ChevronLeft, ChevronRight, Plus, Search, Share2, Trash2, User, Users, X } from "lucide-react";  // Imports implementation dependencies
import type { CalendarShare, CalendarShareInvitation, CalendarSharePermission, CustomCalendar, GroupEvent, SharedCalendarId } from "../types/protocol";  // Imports implementation dependencies
import { ShareCalendarModal } from "./ShareCalendarModal";  // Imports implementation dependencies
import { CreateCalendarModal } from "./CreateCalendarModal";  // Imports implementation dependencies
import { formatAmPmTime } from "../lib/timeFormat";  // Imports implementation dependencies

const invitationDateFormatter = new Intl.DateTimeFormat("es", {
  day: "numeric",
  month: "short"
});
/**
 * Describe what formatInvitationStart function does.
 */
function formatInvitationStart(value?: string) {
  if (!value) return "Sin fecha";
  const date = new Date(value.replace(" ", "T"));
  if (Number.isNaN(date.getTime())) return "Fecha no válida";
  return `${invitationDateFormatter.format(date)} ${formatAmPmTime(date)}`;
}

/**

 * Describe what LayerCheckboxIndicator function does.

 */

function LayerCheckboxIndicator({
  checked,
  color = "var(--accent)",
  keepColorWhenUnchecked = false
}: {
  checked: boolean;
  color?: string;
  keepColorWhenUnchecked?: boolean;
}) {
  return (
    <span
      className="layer-checkbox-indicator"
      aria-hidden="true"
      style={{
        borderColor: checked || keepColorWhenUnchecked ? color : undefined,
        backgroundColor: checked ? color : "transparent"
      }}
    >
      {checked && <Check size={12} strokeWidth={3} />}
    </span>
  );
}

interface Props {
  date: Date;
  events: GroupEvent[];
  pendingInvitationUids: ReadonlySet<string>;
  calendarInvitations: CalendarShareInvitation[];
  onRespondCalendarInvitation: (invitation: CalendarShareInvitation, response: "ACCEPTED" | "DECLINED") => Promise<void>;
  busyUsers: string[];
  availability: Record<string, "busy" | "available">;
  personalVisible: boolean;
  groupVisible: boolean;
  onBusyUsers: (users: string[]) => void;
  onPersonalVisible: (visible: boolean) => void;
  onGroupVisible: (visible: boolean) => void;
  onCreate: (mode: "personal" | "group") => void;
  onSelectEvent: (event: GroupEvent) => void;
  showCancelled: boolean;
  onShowCancelled: (show: boolean) => void;
  view: "Día" | "Semana" | "Mes" | "Año" | "Agenda";
  onMoveMonth: (direction: -1 | 1) => void;
  onSelectDate: (date: Date) => void;
  currentUser: string;
  friendUsers: string[];
  shareUsers: string[];
  sharedCalendarColors: Record<string, string>;
  shares: CalendarShare[];
  validateUser: (user: string) => Promise<boolean>;
  searchUsers: (query: string) => Promise<string[]>;
  onSaveCalendarShare: (calendar: SharedCalendarId, users: string[], permissions: Record<string, CalendarSharePermission>) => void;
  customCalendars: CustomCalendar[];
  onAddCustomCalendar: (calendar: { name: string; color: string }) => void;
  onToggleCustomCalendar: (id: string) => void;
  onDeleteCustomCalendar: (id: string) => void;
}

/**

 * Describe what Sidebar function does.

 */

export function Sidebar(props: Props) {
  const [createMenu, setCreateMenu] = useState(false);
  const createButtonRef = useRef<HTMLButtonElement>(null);
  const createMenuRef = useRef<HTMLDivElement>(null);
  const [friendSearchOpen, setFriendSearchOpen] = useState(false);
  const [friendSearch, setFriendSearch] = useState("");
  const [shareCalendar, setShareCalendar] = useState<SharedCalendarId | null>(null);
  const [createCalendarOpen, setCreateCalendarOpen] = useState(false);
  const [deleteCalendar, setDeleteCalendar] = useState<CustomCalendar | null>(null);
  const [selectedCalendarInvitation, setSelectedCalendarInvitation] = useState<CalendarShareInvitation | null>(null);
  const [respondingToInvitation, setRespondingToInvitation] = useState(false);
  const [invitationError, setInvitationError] = useState("");
  useEffect(() => {
    if (!createMenu) return;
    const closeOnOutsideClick = (event: PointerEvent) => {
      if (
        event.target instanceof Node
        && !createButtonRef.current?.contains(event.target)
        && !createMenuRef.current?.contains(event.target)
      ) {
        setCreateMenu(false);
      }
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setCreateMenu(false);
    };
    document.addEventListener("pointerdown", closeOnOutsideClick);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsideClick);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [createMenu]);
  const year = props.date.getFullYear();
  const month = props.date.getMonth();
  const invitations = props.events.filter((event) => props.pendingInvitationUids.has(event.uid));
  const visibleCalendarInvitations = props.calendarInvitations.slice(0, 3);
  const visibleEventInvitations = invitations.slice(0, Math.max(0, 3 - visibleCalendarInvitations.length));
  const visibleInvitationCount = visibleCalendarInvitations.length + visibleEventInvitations.length;
  const today = new Date();
  const active = props.date;
  const mondayIndex = (new Date(year, month, 1).getDay() + 6) % 7;
  const firstDay = new Date(year, month, 1 - mondayIndex);
  const activeWeek = new Date(active);
  activeWeek.setDate(activeWeek.getDate() - ((activeWeek.getDay() + 6) % 7));
  activeWeek.setHours(0, 0, 0, 0);
  const activeWeekEnd = new Date(activeWeek);
  activeWeekEnd.setDate(activeWeekEnd.getDate() + 6);
  activeWeekEnd.setHours(23, 59, 59, 999);
  const sameDate = (a: Date, b: Date) =>
    a.getFullYear() === b.getFullYear() &&
    a.getMonth() === b.getMonth() &&
    a.getDate() === b.getDate();
  const sameMonth = year === today.getFullYear() && month === today.getMonth();
  const existingShare = shareCalendar
    ? props.shares.find((share) => share.owner === props.currentUser && share.calendar === shareCalendar)
    : undefined;
  const shareCalendarName = shareCalendar === "personal"
    ? "Mi calendario personal"
    : shareCalendar === "group"
      ? "Reuniones de grupo"
      : props.customCalendars.find((calendar) => calendar.id === shareCalendar)?.name ?? "Calendario";
  const respondToInvitation = async (response: "ACCEPTED" | "DECLINED") => {
    if (!selectedCalendarInvitation || respondingToInvitation) return;
    setRespondingToInvitation(true);
    setInvitationError("");
    try {
      await props.onRespondCalendarInvitation(selectedCalendarInvitation, response);
      setSelectedCalendarInvitation(null);
    } catch (error) {
      setInvitationError(error instanceof Error ? error.message : "No se pudo responder la invitación.");
    } finally {
      setRespondingToInvitation(false);
    }
  };

  const toggleUser = (user: string) => {
    props.onBusyUsers(
      props.busyUsers.includes(user)
        ? props.busyUsers.filter((item) => item !== user)
        : [...props.busyUsers, user]
    );
  };

  return (
    <aside className="sidebar">
      <div className="create-wrap">
        <button ref={createButtonRef} className="create-button" onClick={() => setCreateMenu((open) => !open)}><Plus size={20} /> Crear</button>
        {createMenu && <div className="create-menu" ref={createMenuRef}>
          <button onClick={() => { props.onCreate("personal"); setCreateMenu(false); }}><User size={14} /> Evento personal</button>
          <button onClick={() => { props.onCreate("group"); setCreateMenu(false); }}><Users size={14} /> Reunión de grupo</button>
        </div>}
      </div>

      <section className="mini-calendar">
        <div className="mini-title">
          <span>{props.date.toLocaleDateString("es", { month: "long", year: "numeric" })}</span>
          <div><button onClick={() => props.onMoveMonth(-1)}><ChevronLeft size={14} /></button><button onClick={() => props.onMoveMonth(1)}><ChevronRight size={14} /></button></div>
        </div>
        <div className="weekday-row">{["L", "M", "X", "J", "V", "S", "D"].map((day) => <span key={day}>{day}</span>)}</div>
        <div className="mini-grid">
          {Array.from({ length: 42 }, (_, i) => {
            const cellDate = new Date(firstDay);
            cellDate.setDate(firstDay.getDate() + i);
            const isToday = sameDate(cellDate, today);
            const isActive = sameDate(cellDate, active);
            const inActiveWeek = props.view === "Semana" &&
              cellDate >= activeWeek &&
              cellDate <= activeWeekEnd;
            return (
              <button
                key={i}
                className={[
                  cellDate.getMonth() !== month ? "muted" : "",
                  isToday ? "today" : "",
                  isActive ? "active-date" : "",
                  inActiveWeek ? "active-week" : ""
                ].filter(Boolean).join(" ")}
                onClick={() => props.onSelectDate(new Date(cellDate))}
              >
                {cellDate.getDate()}
              </button>
            );
          })}
        </div>
      </section>

      <section className="calendar-layers">
        <div className="calendar-layers-heading">
          <h3>Capas</h3>
          <button
            type="button"
            className="add-calendar-button"
            aria-label="Crear nuevo calendario"
            title="Crear nuevo calendario"
            onClick={() => setCreateCalendarOpen(true)}
          >
            <Plus size={15} />
          </button>
        </div>
        <div className="calendar-layer-row">
          <label className="custom-checkbox-row">
            <input type="checkbox" checked={props.personalVisible} onChange={(e) => props.onPersonalVisible(e.target.checked)} />
            <LayerCheckboxIndicator checked={props.personalVisible} />
            Mi calendario personal
          </label>
          <button
            type="button"
            className={`share-calendar-button ${existingShare && shareCalendar === "personal" ? "has-shares" : ""}`}
            aria-label="Compartir Mi calendario personal"
            title="Compartir Mi calendario personal"
            onClick={() => setShareCalendar("personal")}
          ><Share2 size={15} /></button>
        </div>
        <div className="calendar-layer-row">
          <label className="custom-checkbox-row">
            <input type="checkbox" checked={props.groupVisible} onChange={(e) => props.onGroupVisible(e.target.checked)} />
            <LayerCheckboxIndicator checked={props.groupVisible} />
            Reuniones de grupo
          </label>
          <button
            type="button"
            className={`share-calendar-button ${props.shares.some((share) => share.owner === props.currentUser && share.calendar === "group") ? "has-shares" : ""}`}
            aria-label="Compartir Reuniones de grupo"
            title="Compartir Reuniones de grupo"
            onClick={() => setShareCalendar("group")}
          ><Share2 size={15} /></button>
        </div>
        {props.customCalendars.map((calendar) => (
          <div className="calendar-layer-row custom-calendar-row" key={calendar.id}>
            <label className="custom-checkbox-row">
              <input
                type="checkbox"
                checked={calendar.visible}
                onChange={() => props.onToggleCustomCalendar(calendar.id)}
              />
              <LayerCheckboxIndicator
                checked={calendar.visible}
                color={calendar.color}
                keepColorWhenUnchecked
              />
              {calendar.name}
            </label>
            <div className="custom-calendar-actions">
              <button
                type="button"
                className={`share-calendar-button ${props.shares.some((share) => share.owner === props.currentUser && share.calendar === calendar.id) ? "has-shares" : ""}`}
                aria-label={`Compartir ${calendar.name}`}
                title={`Compartir ${calendar.name}`}
                onClick={() => setShareCalendar(calendar.id)}
              >
                <Share2 size={14} />
              </button>
              <button
                type="button"
                className="delete-calendar-button"
                aria-label={`Eliminar ${calendar.name}`}
                title={`Eliminar ${calendar.name}`}
                onClick={() => setDeleteCalendar(calendar)}
              >
                <Trash2 size={14} />
              </button>
            </div>
          </div>
        ))}
        <label className="custom-checkbox-row">
          <input type="checkbox" checked={props.showCancelled} onChange={(e) => props.onShowCancelled(e.target.checked)} />
          <LayerCheckboxIndicator checked={props.showCancelled} />
          Mostrar cancelados / expirados
        </label>
      </section>

      <section className="calendar-layers">
        <div className="friends-heading">
          <h3>Amigos</h3>
          {friendSearchOpen && (
            <div className="friend-search-pill">
              <Search size={14} />
              <input
                autoFocus
                value={friendSearch}
                onChange={(event) => setFriendSearch(event.target.value)}
                placeholder="Nombre de usuario"
                aria-label="Filtrar amigos por nombre de usuario"
              />
            </div>
          )}
          <button
            type="button"
            className={`friend-search-button ${friendSearchOpen ? "open" : ""}`}
            aria-label={friendSearchOpen ? "Cerrar búsqueda de amigos" : "Buscar amigos"}
            title={friendSearchOpen ? "Cerrar búsqueda" : "Buscar amigos"}
            aria-expanded={friendSearchOpen}
            onClick={() => {
              setFriendSearchOpen((open) => !open);
              if (friendSearchOpen) setFriendSearch("");
            }}
          >
            {friendSearchOpen ? <X size={14} /> : <Search size={14} />}
          </button>
        </div>
        {props.friendUsers
          .filter((user) => user.toLocaleLowerCase().startsWith(friendSearch.trim().toLocaleLowerCase()))
          .map((user) => (
          <label className="friend-row" key={user}>
            <input
              type="checkbox"
              className="friend-checkbox"
              checked={props.busyUsers.includes(user)}
              onChange={() => toggleUser(user)}
            />
            <span
              className="friend-checkbox-indicator"
              aria-hidden="true"
              style={{
                borderColor: props.sharedCalendarColors[user],
                backgroundColor: props.busyUsers.includes(user)
                  ? props.sharedCalendarColors[user]
                  : "transparent"
              } as CSSProperties}
            >
              {props.busyUsers.includes(user) && <Check size={12} strokeWidth={3} />}
            </span>
            {user}
            <small className={`availability-state ${props.busyUsers.includes(user) ? "available" : "unknown"}`}>
              {props.busyUsers.includes(user) ? "Visible" : "Oculto"}
            </small>
          </label>
        ))}
      </section>

      <section className="invitations">
        <h3><CalendarDays size={15} /> Invitaciones <b>{visibleInvitationCount}</b></h3>
        {visibleCalendarInvitations.map((invitation) => (
          <button key={`${invitation.owner}:${invitation.calendar}`} onClick={() => {
            setInvitationError("");
            setSelectedCalendarInvitation(invitation);
          }}>
            <span className="invite-dot" />
            <span><strong>Calendario compartido</strong><small>{invitation.owner} te invitó a ver su calendario</small></span>
          </button>
        ))}
        {visibleEventInvitations.map((event) => (
          <button key={event.uid} onClick={() => props.onSelectEvent(event)}>
            <span className="invite-dot" />
            <span><strong>{event.payload.title ?? "Reunión"}</strong><small>Pendiente de respuesta · {formatInvitationStart(event.payload.start)}</small></span>
          </button>
        ))}
      </section>
      <ShareCalendarModal
        open={shareCalendar !== null}
        calendar={shareCalendar}
        calendarName={shareCalendarName}
        currentUser={props.currentUser}
        users={props.shareUsers}
        initialUsers={[...new Set([...(existingShare?.users ?? []), ...(existingShare?.pending_users ?? [])])]}
        initialPermissions={
          Object.fromEntries([...new Set([...(existingShare?.users ?? []), ...(existingShare?.pending_users ?? [])])].map((item) => [
            item,
            existingShare?.permissions?.[item]
              ?? (existingShare?.permission === "freebusy"
                || existingShare?.permission === "details"
                || existingShare?.permission === "edit"
                ? existingShare.permission
                : "details")
          ]))
        }
        validateUser={props.validateUser}
        searchUsers={props.searchUsers}
        onClose={() => setShareCalendar(null)}
        onSave={(users, permissions) => {
          if (!shareCalendar) return;
          props.onSaveCalendarShare(shareCalendar, users, permissions);
          setShareCalendar(null);
        }}
      />
      {selectedCalendarInvitation && (
        <div className="modal-backdrop" onMouseDown={(event) => event.target === event.currentTarget && setSelectedCalendarInvitation(null)}>
          <section className="share-modal calendar-invitation-modal" role="dialog" aria-modal="true" aria-labelledby="calendar-invitation-title">
            <header>
              <div>
                <h2 id="calendar-invitation-title">Invitación para ver un calendario</h2>
                <small>Compartido por {selectedCalendarInvitation.owner}</small>
              </div>
              <button className="icon-button" aria-label="Cerrar" onClick={() => setSelectedCalendarInvitation(null)}><X size={18} /></button>
            </header>
            <div className="share-modal-body">
              <p><strong>{selectedCalendarInvitation.owner}</strong> te invita a consultar su calendario. Si aceptas, podrás verlo en la sección Amigos.</p>
              {invitationError && <p className="auth-error" role="alert">{invitationError}</p>}
            </div>
            <footer>
              <button className="subtle-button" type="button" disabled={respondingToInvitation} onClick={() => void respondToInvitation("DECLINED")}>Rechazar</button>
              <button className="primary-button" type="button" disabled={respondingToInvitation} onClick={() => void respondToInvitation("ACCEPTED")}>
                {respondingToInvitation ? "Procesando..." : "Aceptar invitación"}
              </button>
            </footer>
          </section>
        </div>
      )}
      <CreateCalendarModal
        open={createCalendarOpen}
        onClose={() => setCreateCalendarOpen(false)}
        onSave={(calendar) => {
          props.onAddCustomCalendar(calendar);
          setCreateCalendarOpen(false);
        }}
      />
      {deleteCalendar && (
        <div className="modal-backdrop" onMouseDown={(event) => event.target === event.currentTarget && setDeleteCalendar(null)}>
          <section className="delete-calendar-modal" role="dialog" aria-modal="true" aria-labelledby="delete-calendar-title">
            <header>
              <h2 id="delete-calendar-title">Eliminar calendario</h2>
              <button className="icon-button" type="button" aria-label="Cerrar" onClick={() => setDeleteCalendar(null)}>
                <X size={18} />
              </button>
            </header>
            <div className="delete-calendar-body">
              ¿Eliminar <strong>{deleteCalendar.name}</strong>? Esta acción quitará la capa de tu lista.
            </div>
            <footer>
              <button className="subtle-button" type="button" onClick={() => setDeleteCalendar(null)}>Cancelar</button>
              <button
                className="danger-button"
                type="button"
                onClick={() => {
                  props.onDeleteCustomCalendar(deleteCalendar.id);
                  setDeleteCalendar(null);
                }}
              >
                Eliminar
              </button>
            </footer>
          </section>
        </div>
      )}
    </aside>
  );
}
