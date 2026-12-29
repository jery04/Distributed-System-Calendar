/**
 * EventModal script.
 * Provides implementation and supporting behavior for the project.
 */
import { useEffect, useState } from "react";  // Imports implementation dependencies
import { AlertTriangle, CalendarPlus, Check, MapPin, Plus, Search, User, UserPlus, Users, X } from "lucide-react";  // Imports implementation dependencies
import type { CustomCalendar, GroupEvent } from "../types/protocol";  // Imports implementation dependencies

/**

 * Describe what defaultLocalTime function does.

 */

function defaultLocalTime(hourOffset: number) {
  const date = new Date();
  date.setMinutes(0, 0, 0);
  date.setHours(date.getHours() + hourOffset);
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}T${String(date.getHours()).padStart(2, "0")}:${String(date.getMinutes()).padStart(2, "0")}`;
}

interface Props {
  open: boolean;
  initialMode: "personal" | "group";
  initialStart?: string;
  initialEnd?: string;
  user: string;
  customCalendars: CustomCalendar[];
  availability: Record<string, "busy" | "available">;
  checkAvailability: (
    users: string[],
    start: string,
    end: string,
    excludeUid?: string
  ) => Promise<Record<string, "busy" | "available">>;
  validateParticipant: (user: string) => Promise<boolean>;
  searchUsers: (query: string) => Promise<string[]>;
  editingEvent: GroupEvent | null;
  onClose: () => void;
  onSavePersonal: (event: { title: string; description: string; start: string; end: string; tzid: string; calendar_id?: string; visibility?: "private" | "public"; availability?: "busy" | "free"; privacy?: "private" | "public"; hide?: boolean }, existing?: GroupEvent) => void;
  onSaveGroup: (event: { title: string; description: string; location: string; start: string; end: string; calendar_id?: string; participants: { user_id: string; role: "REQUIRED" | "OPTIONAL" }[]; rule: "ALL" | "MAJORITY" | "QUORUM" | "ORGANIZER"; quorum: number }, existing?: GroupEvent) => void;
}

/**

 * Describe what inputDateTime function does.

 */

function inputDateTime(value?: string) {
  if (!value) return "";
  const date = new Date(value.replace(" ", "T"));
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}T${String(date.getHours()).padStart(2, "0")}:${String(date.getMinutes()).padStart(2, "0")}`;
}

/**

 * Describe what initialCustomCalendarId function does.

 */

function initialCustomCalendarId(event: GroupEvent | null, customCalendars: CustomCalendar[]) {
  const calendarId = event?.payload.calendar_id;
  if (typeof calendarId === "string" && customCalendars.some((calendar) => calendar.id === calendarId)) {
    return calendarId;
  }
  return "";
}

/**

 * Describe what EventModal function does.

 */

export function EventModal(props: Props) {
  const [tab, setTab] = useState<"personal" | "group">("personal");
  const [customCalendarId, setCustomCalendarId] = useState("");
  const [title, setTitle] = useState("Nueva actividad");
  const [description, setDescription] = useState("");
  const [location, setLocation] = useState("");
  const [start, setStart] = useState(() => defaultLocalTime(1));
  const [end, setEnd] = useState(() => defaultLocalTime(2));
  const [visibility, setVisibility] = useState<"private" | "public">("public");
  const [availability, setAvailability] = useState<"busy" | "free">("busy");
  const [hideFromFreebusy, setHideFromFreebusy] = useState(false);
  const [rule, setRule] = useState<"ALL" | "MAJORITY" | "QUORUM" | "ORGANIZER">("ALL");
  const [participants, setParticipants] = useState<string[]>([]);
  const [participantDraft, setParticipantDraft] = useState("");
  const [participantPickerOpen, setParticipantPickerOpen] = useState(false);
  const [participantError, setParticipantError] = useState("");
  const [checkingParticipant, setCheckingParticipant] = useState(false);
  const [registeredMatches, setRegisteredMatches] = useState<string[]>([]);
  const [searchingParticipants, setSearchingParticipants] = useState(false);
  const [participantSearchError, setParticipantSearchError] = useState("");
  const [checkedAvailability, setCheckedAvailability] = useState<Record<string, "busy" | "available">>({});
  const [availabilityWarning, setAvailabilityWarning] = useState("");
  const availableParticipants = Array.from(new Set(Object.keys(props.availability)))
    .filter((user) => user !== props.user);

  useEffect(() => {
    if (!props.open || !start || !end || new Date(start) >= new Date(end)) return;
    let active = true;
    const users = tab === "group" ? Array.from(new Set([props.user, ...participants])) : [props.user];
    const excludeUid = props.editingEvent?.uid;
    props.checkAvailability(users, new Date(start).toISOString(), new Date(end).toISOString(), excludeUid)
      .then((result) => {
        if (active) {
          setCheckedAvailability(result);
          setAvailabilityWarning("");
        }
      })
      .catch(() => {
        if (active) setAvailabilityWarning("No se pudo consultar la disponibilidad; se verificará al guardar.");
      });
    return () => { active = false; };
  }, [props.open, props.user, props.checkAvailability, props.editingEvent?.uid, props.editingEvent?.organizer, tab, participants, start, end]);

  useEffect(() => {
    if (!props.open || !participantPickerOpen) return;
    const query = participantDraft.trim().toLowerCase();
    if (query.length < 3) {
      setRegisteredMatches([]);
      setSearchingParticipants(false);
      setParticipantSearchError("");
      return;
    }
    let active = true;
    setSearchingParticipants(true);
    setParticipantSearchError("");
    const timeout = window.setTimeout(() => {
      void props.searchUsers(query)
        .then((matches) => {
          if (active) {
            setRegisteredMatches(matches);
            setSearchingParticipants(false);
            setParticipantError(matches.length === 0
              ? "Este usuario no existe o no está registrado."
              : "");
          }
        })
        .catch(() => {
          if (active) {
            setRegisteredMatches([]);
            setSearchingParticipants(false);
            setParticipantSearchError("No se pudieron buscar usuarios.");
          }
        });
    }, 120);
    return () => {
      active = false;
      window.clearTimeout(timeout);
    };
  }, [props.open, props.searchUsers, participantPickerOpen, participantDraft]);

  const conflicts = (tab === "group" ? [props.user, ...participants] : [props.user])
    .some((candidate) => checkedAvailability[candidate] === "busy");
  const invalidWindow = !title.trim() || !start || !end || new Date(start) >= new Date(end);
  const participantQuery = participantDraft.trim().toLowerCase();
  const availableParticipantOptions = (participantQuery.length >= 3
    ? registeredMatches
    : participantQuery
      ? []
      : availableParticipants)
    .filter((user) => user.toLowerCase() !== props.user.toLowerCase())
    .filter((user) => !participants.some((participant) => participant.toLowerCase() === user.toLowerCase()))
    .filter((user) => !participantQuery || user.toLowerCase().startsWith(participantQuery));
  const canEditOwnerSettings = !props.editingEvent || props.editingEvent.organizer === props.user;
  const canChooseCustomCalendar = !props.editingEvent || props.editingEvent.organizer === props.user;

  useEffect(() => {
    if (props.open) {
      const event = props.editingEvent;
      setTab(event?.kind ?? props.initialMode);
      setCustomCalendarId(initialCustomCalendarId(event, props.customCalendars));
      setTitle(event?.payload.title ?? "Nueva actividad");
      setDescription(event?.payload.description ?? "");
      setLocation(event?.payload.location ?? "");
      setStart(inputDateTime(event?.payload.start) || props.initialStart || defaultLocalTime(1));
      setEnd(inputDateTime(event?.payload.end) || props.initialEnd || defaultLocalTime(2));
      setVisibility(event?.payload.visibility ?? "public");
      setAvailability(event?.payload.availability ?? "busy");
      setHideFromFreebusy(event?.payload.hide_from_freebusy ?? false);
      setRule(event?.payload.confirmation_rule ?? "ALL");
      setParticipants(event?.participants ?? []);
      setParticipantDraft("");
      setParticipantPickerOpen(false);
      setParticipantError("");
      setCheckingParticipant(false);
      setRegisteredMatches([]);
      setSearchingParticipants(false);
      setParticipantSearchError("");
    }
  }, [props.open, props.initialMode, props.initialStart, props.initialEnd, props.editingEvent, props.customCalendars]);

  if (!props.open) return null;

  const changeTab = (mode: "personal" | "group") => {
    setTab(mode);
  };

  const addParticipant = async (value = participantDraft) => {
    const user = value.trim().toLowerCase();
    if (!/^[a-z0-9][a-z0-9_.-]{2,31}$/.test(user)) {
      setParticipantError("Identificador de usuario no válido.");
      return;
    }
    if (user === props.user) {
      setParticipantError("No puedes añadir tu propio usuario.");
      return;
    }
    if (participants.some((participant) => participant.toLowerCase() === user)) {
      setParticipantDraft("");
      return;
    }
    setCheckingParticipant(true);
    setParticipantError("");
    try {
      if (!await props.validateParticipant(user)) {
        setParticipantError("Este usuario no existe o no está registrado.");
        return;
      }
      setParticipants((current) => current.includes(user) ? current : [...current, user]);
      setParticipantDraft("");
      setParticipantPickerOpen(false);
      setRegisteredMatches([]);
    } catch (error) {
      const reason = error instanceof Error ? error.message : "Error desconocido";
      setParticipantError(`No se pudo verificar el usuario: ${reason}`);
    } finally {
      setCheckingParticipant(false);
    }
  };

  const submit = () => {
    const calendarIdToSave = canChooseCustomCalendar
      ? (customCalendarId || undefined)
      : props.editingEvent?.payload.calendar_id;
    if (tab === "personal") {
      props.onSavePersonal({
        title,
        description,
        start: new Date(start).toISOString(),
        end: new Date(end).toISOString(),
        tzid: Intl.DateTimeFormat().resolvedOptions().timeZone,
        calendar_id: calendarIdToSave,
        ...(canEditOwnerSettings ? {
          visibility,
          availability,
          privacy: visibility,
          hide: hideFromFreebusy
        } : {})
      }, props.editingEvent ?? undefined);
    } else {
      if (participants.length === 0) return;
      props.onSaveGroup({
        title,
        description,
        location,
        start: new Date(start).toISOString(),
        end: new Date(end).toISOString(),
        calendar_id: calendarIdToSave,
        participants: participants.map((user_id) => ({ user_id, role: "REQUIRED" })),
        rule,
        quorum: Math.min(2, participants.length)
      }, props.editingEvent ?? undefined);
    }
  };

  return (
    <div className="modal-backdrop" onMouseDown={(e) => e.target === e.currentTarget && props.onClose()}>
      <section className="event-modal">
        <header>
          <h2><CalendarPlus size={18} /> {props.editingEvent ? "Editar" : "Crear"}</h2>
          <button className="icon-button" onClick={props.onClose}><X size={18} /></button>
        </header>
        <div className="modal-tabs">
          <button className={tab === "personal" ? "active" : ""} onClick={() => changeTab("personal")}><User size={14} /> Evento personal</button>
          <button className={tab === "group" ? "active" : ""} onClick={() => changeTab("group")}><Users size={14} /> Reunión de grupo</button>
        </div>
        <div className="modal-body">
          <label>Título<input value={title} onChange={(e) => setTitle(e.target.value)} /></label>
          <label>Descripción<textarea rows={3} value={description} onChange={(e) => setDescription(e.target.value)} placeholder="Añade detalles del evento" /></label>
          {canChooseCustomCalendar && (
            <label>Calendario personalizado (opcional)
              <select value={customCalendarId} onChange={(event) => setCustomCalendarId(event.target.value)}>
                <option value="">Sin calendario personalizado</option>
                {props.customCalendars.map((calendar) => (
                  <option key={calendar.id} value={calendar.id}>
                    {calendar.name}{calendar.visible ? "" : " (oculto)"}
                  </option>
                ))}
              </select>
            </label>
          )}
          {tab === "group" && <label><MapPin size={14} /> Ubicación<input value={location} onChange={(e) => setLocation(e.target.value)} placeholder="Sala Atlas" /></label>}
          <div className="field-row">
            <label>Inicio<input type="datetime-local" value={start} onChange={(e) => setStart(e.target.value)} /></label>
            <label>Fin<input type="datetime-local" value={end} onChange={(e) => setEnd(e.target.value)} /></label>
          </div>
          {tab === "personal" ? (
            canEditOwnerSettings && <>
              <div className="field-row">
                <label>Visibilidad<select value={visibility} onChange={(e) => setVisibility(e.target.value as typeof visibility)}>
                  <option value="private">Privado</option>
                  <option value="public">Público</option>
                </select></label>
                <label>Disponibilidad<select value={availability} onChange={(e) => setAvailability(e.target.value as typeof availability)}>
                  <option value="busy">Ocupado</option>
                  <option value="free">Disponible</option>
                </select></label>
              </div>
              <label className="availability-hide-row">
                <input type="checkbox" checked={hideFromFreebusy} onChange={(e) => setHideFromFreebusy(e.target.checked)} />
                <span className="availability-hide-indicator" aria-hidden="true">
                  {hideFromFreebusy && <Check size={12} strokeWidth={3} />}
                </span>
                <span className="availability-hide-copy">
                  <span>Ocultar disponibilidad, los demás no verán si estás ocupado</span>
                </span>
              </label>
            </>
          ) : (
            <>
              <label>Participantes</label>
              <div className="participant-picker-wrap">
                <div className="participant-picker">
                  {participants.map((user) => (
                    <span className="participant-chip" key={user}>
                      {user}
                      <button type="button" aria-label={`Eliminar ${user}`} onClick={() => setParticipants((current) => current.filter((item) => item !== user))}>
                        <X size={13} />
                      </button>
                    </span>
                  ))}
                  <button
                    type="button"
                    className="add-participants-button"
                    aria-expanded={participantPickerOpen}
                    aria-controls="participant-options"
                    onClick={() => setParticipantPickerOpen((open) => !open)}
                  >
                    {participantPickerOpen ? <Plus size={15} /> : <UserPlus size={15} />}
                    Añadir participantes
                  </button>
                </div>
                {participantPickerOpen && (
                  <div className="participant-options" id="participant-options">
                    <div className="participant-add">
                      <div className="participant-search">
                        <Search size={14} aria-hidden="true" />
                        <input
                          aria-label="Buscar usuarios participantes"
                          value={participantDraft}
                          onChange={(event) => {
                            setParticipantDraft(event.target.value);
                            setParticipantError("");
                            setParticipantSearchError("");
                          }}
                          disabled={checkingParticipant}
                          onKeyDown={(event) => {
                            if (event.key === "Enter") {
                              event.preventDefault();
                              addParticipant();
                            }
                          }}
                          placeholder="Buscar usuario"
                          autoComplete="off"
                        />
                      </div>
                    </div>
                    {participantError && <span className="auth-error" role="alert">{participantError}</span>}
                    {participantSearchError && <span className="auth-error" role="alert">{participantSearchError}</span>}
                    {searchingParticipants && <span className="participant-search-status" role="status">Buscando usuarios...</span>}
                    {availableParticipantOptions.map((user) => (
                      <button className="participant-option" type="button" key={user} disabled={checkingParticipant} onClick={() => void addParticipant(user)}>
                        <UserPlus size={14} /> {user}
                      </button>
                    ))}
                    {participantQuery.length > 0 && participantQuery.length < 3 && (
                      <span className="participant-search-status" role="status">Escribe al menos 3 caracteres.</span>
                    )}
                  </div>
                )}
              </div>
              <label>Confirmación<select value={rule} onChange={(e) => setRule(e.target.value as typeof rule)}>
                <option value="ALL">Todos deben aceptar</option>
                <option value="MAJORITY">Mayoría</option>
                <option value="QUORUM">Quórum — hasta 2</option>
                <option value="ORGANIZER">Organizador</option>
              </select></label>
            </>
          )}
          {conflicts && <div className="conflict-warning"><AlertTriangle size={15} /> Hay un conflicto de disponibilidad para este horario.</div>}
          {availabilityWarning && <div className="conflict-warning"><AlertTriangle size={15} /> {availabilityWarning}</div>}
        </div>
        <footer>
          <button className="subtle-button" onClick={props.onClose}>Cancelar</button>
          <button className="primary-button" onClick={submit} disabled={invalidWindow || (tab === "group" && participants.length === 0)}>Guardar</button>
        </footer>
      </section>
    </div>
  );
}
