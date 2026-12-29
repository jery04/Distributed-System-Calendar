/**
 * EventDetailModal script.
 * Provides implementation and supporting behavior for the project.
 */
import { useEffect, useState } from "react";  // Imports implementation dependencies
import { Check, CircleX, Clock3, RotateCcw, X } from "lucide-react";  // Imports implementation dependencies
import type { CustomCalendar, GroupEvent } from "../types/protocol";  // Imports implementation dependencies
import { formatAmPmTime } from "../lib/timeFormat";  // Imports implementation dependencies

const dateFormatter = new Intl.DateTimeFormat("es", {
  day: "numeric",
  month: "short",
  year: "numeric"
});

/**

 * Describe what attendanceLabel function does.

 */

function attendanceLabel(status?: string) {
  switch (status) {
    case "ACCEPTED":
    case "STALE_ACCEPTED":
    case "LATE_ACCEPTED":
      return "Aceptó";
    case "DECLINED":
    case "STALE_DECLINED":
    case "LATE_DECLINED":
      return "Rechazó";
    case "TENTATIVE":
    case "STALE_TENTATIVE":
    case "LATE_TENTATIVE":
      return "Quizá";
    default:
      return "Sin votar";
  }
}

/**

 * Describe what formatDateTime function does.

 */

function formatDateTime(value?: string) {
  if (!value) return "Sin fecha";
  const date = new Date(value.replace(" ", "T"));
  return Number.isNaN(date.getTime())
    ? "Fecha no válida"
    : `${dateFormatter.format(date)}, ${formatAmPmTime(date)}`;
}

/**

 * Describe what formatDateTimeRange function does.

 */

function formatDateTimeRange(start?: string, end?: string) {
  return `${formatDateTime(start)} – ${formatDateTime(end)}`;
}

interface Props {
  event: GroupEvent | null;
  attendance: Record<string, string>;
  counters: Record<string, { proposed_start?: string; proposed_end?: string }>;
  currentUser: string;
  canEdit: boolean;
  customCalendars: CustomCalendar[];
  onClose: () => void;
  onReply: (partstat: "ACCEPTED" | "DECLINED" | "TENTATIVE") => void;
  onCounter: (start: string, end: string) => Promise<void>;
  onAcceptCounter: (counterUser: string) => void;
  onDeclineCounter: (counterUser: string) => void;
  onClosePoll: () => void;
  onReopen: () => void;
  onCancel: () => void;
  onDelete: () => void;
  onEdit: () => void;
}

/**

 * Describe what EventDetailModal function does.

 */

export function EventDetailModal(props: Props) {
  const [counterOpen, setCounterOpen] = useState(false);
  const [counterStart, setCounterStart] = useState("");
  const [counterEnd, setCounterEnd] = useState("");
  const [counterError, setCounterError] = useState("");
  const [counterSubmitting, setCounterSubmitting] = useState(false);
  const [counterConflict, setCounterConflict] = useState(false);
  const event = props.event;
  useEffect(() => {
    setCounterOpen(false);
    setCounterStart("");
    setCounterEnd("");
    setCounterError("");
    setCounterSubmitting(false);
    setCounterConflict(false);
  }, [event?.uid]);
  if (!event) return null;
  const isOrganizer = event.organizer === props.currentUser;
  const isParticipant = event.participants.includes(props.currentUser);
  const response = props.attendance[props.currentUser];
  const visibility = event.payload.visibility ?? (event.payload.privacy === "public" ? "public" : "private");
  const availability = event.availability === "available" || event.maskedAvailability === "available"
    ? "free"
    : event.availability === "busy" || event.maskedAvailability === "busy"
      ? "busy"
      : event.payload.availability;
  const availabilityHidden = event.availability_hidden === true
    || event.availabilityHidden === true
    || event.payload.hide_from_freebusy === true;
  const customCalendar = event.payload.calendar_id
    ? props.customCalendars.find((calendar) => calendar.id === event.payload.calendar_id)
    : undefined;
  const calendarName = customCalendar?.name
    ?? (event.kind === "personal" ? "Mi calendario personal" : "Reuniones de grupo");
  const availabilityLabel = availabilityHidden
    ? "Disponibilidad no definida"
    : availability === "free"
      ? "Disponible"
      : availability === "busy"
        ? "Ocupado"
        : "Disponibilidad no disponible";
  const canReply = event.kind === "group"
    && isParticipant
    && event.state !== "CANCELLED"
    && event.state !== "EXPIRED"
    && (event.state === "PROPOSED" || !response || response === "NEEDS_ACTION");
  const canClosePoll = isOrganizer && event.state === "PROPOSED";
  const canReopen = isOrganizer
    && event.kind === "group"
    && event.state !== "PROPOSED"
    && event.state !== "CANCELLED"
    && event.state !== "EXPIRED";
  const canEditEvent = props.canEdit && event.state !== "CANCELLED" && event.state !== "EXPIRED";
  const canDeleteEvent = props.canEdit && event.kind === "personal" && event.state !== "CANCELLED";
  const canCancelEvent = props.canEdit && event.kind === "group" && event.state !== "CANCELLED";
  const hasFooterActions = canClosePoll || canReopen || canEditEvent || canDeleteEvent || canCancelEvent;
  const visibleCounters = Object.entries(props.counters)
    .filter(([user]) => isOrganizer || user === props.currentUser);
  const displayState = (() => {
    if (event.kind === "personal") {
      if (event.state === "CANCELLED") return "CANCELADA";
      if (event.state === "EXPIRED") return "EXPIRADA";
      const start = event.payload.start ? new Date(event.payload.start.replace(" ", "T")) : null;
      const end = event.payload.end ? new Date(event.payload.end.replace(" ", "T")) : null;
      const now = Date.now();
      if (
        start && end
        && !Number.isNaN(start.getTime())
        && !Number.isNaN(end.getTime())
        && start.getTime() <= now
        && end.getTime() > now
      ) return "EN CURSO";
      if (end && !Number.isNaN(end.getTime()) && end.getTime() <= now) return "REALIZADO";
      return "PENDIENTE";
    }
    if (event.state === "PROPOSED") return "PENDIENTE";
    if (event.state === "CONFIRMED") return "CONFIRMADA";
    if (event.state === "NOT_CONFIRMED") return "NO CONFIRMADA";
    if (event.state === "EXPIRED") return "EXPIRADA";
    return "CANCELADA";
  })();
  return (
    <div className="modal-backdrop" onMouseDown={(e) => e.target === e.currentTarget && props.onClose()}>
      <section className="detail-modal">
        <header><div><h2>{event.payload.title ?? "Reunión"}</h2></div><button className="icon-button" onClick={props.onClose}><X size={18} /></button></header>
        <div className="detail-meta">
          <span><b>Estado</b>{displayState}</span>
          {isOrganizer
            ? <span><b>Calendario</b>{calendarName}</span>
            : <span><b>Disponibilidad</b>{availabilityLabel}</span>}
          <span><b>Organizador</b>{event.organizer}</span>
          <span><b>Horario</b>{formatDateTimeRange(event.payload.start, event.payload.end)}</span>
          {isOrganizer && event.kind === "personal" && (
            <>
              <span><b>Visibilidad</b>{visibility === "public" ? "Público" : "Privado"}</span>
              <span><b>Disponibilidad</b>{availability === "free" ? "Disponible" : "Ocupado"}</span>
            </>
          )}
        </div>
        {event.payload.description?.trim() && (
          <section className="event-description">
            <h3>Descripción</h3>
            <p>{event.payload.description}</p>
          </section>
        )}
        {event.kind === "group" && (
          <section>
            <h3>Asistencia</h3>
            {event.participants.map((user) => (
              <div className="attendee" key={user}>
                <span className={`avatar ${user}`}>{user[0].toUpperCase()}</span>
                <strong>{user}</strong>
                <em>{attendanceLabel(props.attendance[user])}</em>
              </div>
            ))}
          </section>
        )}
        {event.kind === "group" && visibleCounters.length > 0 && (
          <section>
            <h3>{isOrganizer ? "Horarios propuestos" : "Mi propuesta"}</h3>
            {visibleCounters.map(([user, counter]) => (
              <div className="counter-offer" key={user}>
                <div className="counter-offer-details">
                  <strong>{user}</strong>
                  <em>{formatDateTimeRange(counter.proposed_start, counter.proposed_end)}</em>
                </div>
                {isOrganizer && event.state !== "CANCELLED" && event.state !== "EXPIRED" && (
                  <div className="counter-offer-actions">
                    <button onClick={() => props.onAcceptCounter(user)}>Re-anclar</button>
                    <button onClick={() => props.onDeclineCounter(user)}>Rechazar propuesta</button>
                  </div>
                )}
              </div>
            ))}
          </section>
        )}
        {canReply && (
          <div className="decision-actions">
            <button className="accept" onClick={() => props.onReply("ACCEPTED")}><Check size={15} /> Aceptar</button>
            <button onClick={() => props.onReply("DECLINED")}><CircleX size={15} /> Rechazar</button>
            <button onClick={() => props.onReply("TENTATIVE")}><Clock3 size={15} /> Quizá</button>
            {event.state === "PROPOSED" && <button onClick={() => {
              const start = event.payload.start ? new Date(event.payload.start.replace(" ", "T")) : new Date();
              const end = event.payload.end ? new Date(event.payload.end.replace(" ", "T")) : new Date(start.getTime() + 60 * 60 * 1000);
              start.setHours(start.getHours() + 1);
              end.setHours(end.getHours() + 1);
              const toLocal = (date: Date) => `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}T${String(date.getHours()).padStart(2, "0")}:${String(date.getMinutes()).padStart(2, "0")}`;
              setCounterStart(toLocal(start));
              setCounterEnd(toLocal(end));
              setCounterError("");
              setCounterConflict(false);
              setCounterOpen(true);
            }}>Proponer otro horario</button>}
          </div>
        )}
        {counterOpen && event.state === "PROPOSED" && isParticipant && (
          <div className="counter-form">
            <label>Nuevo inicio<input type="datetime-local" value={counterStart} onChange={(e) => {
              setCounterStart(e.target.value);
              setCounterError("");
              setCounterConflict(false);
            }} /></label>
            <label>Nuevo fin<input type="datetime-local" value={counterEnd} onChange={(e) => {
              setCounterEnd(e.target.value);
              setCounterError("");
              setCounterConflict(false);
            }} /></label>
            <button disabled={counterSubmitting || counterConflict || !counterStart || !counterEnd || new Date(counterStart) >= new Date(counterEnd)}
              onClick={async () => {
                setCounterSubmitting(true);
                setCounterError("");
                try {
                  await props.onCounter(new Date(counterStart).toISOString(), new Date(counterEnd).toISOString());
                  setCounterOpen(false);
                } catch (error) {
                  const message = error instanceof Error ? error.message : String(error);
                  setCounterError(message);
                  setCounterConflict(message === "El horario propuesto se superpone con otro evento tuyo.");
                } finally {
                  setCounterSubmitting(false);
                }
              }}>Enviar propuesta</button>
            {counterError && <p className="counter-error" role="alert">{counterError}</p>}
          </div>
        )}
        {hasFooterActions && (
          <footer>
            {canClosePoll && <button onClick={props.onClosePoll}>Cerrar votación</button>}
            {canReopen && <button onClick={props.onReopen}><RotateCcw size={14} /> Reabrir</button>}
            {canEditEvent && <button onClick={props.onEdit}>Editar evento</button>}
            {canDeleteEvent && <button className="danger" onClick={props.onDelete}>Eliminar</button>}
            {canCancelEvent && <button className="danger" onClick={props.onCancel}>Cancelar reunión</button>}
          </footer>
        )}
      </section>
    </div>
  );
}
