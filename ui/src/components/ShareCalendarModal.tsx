import { useEffect, useRef, useState } from "react";
import { Search, UserPlus, X } from "lucide-react";
import type { CalendarSharePermission, SharedCalendarId } from "../types/protocol";

interface Props {
  open: boolean;
  calendar: SharedCalendarId | null;
  calendarName: string;
  currentUser: string;
  users: string[];
  initialUsers: string[];
  initialPermission: CalendarSharePermission;
  validateUser: (user: string) => Promise<boolean>;
  onClose: () => void;
  onSave: (users: string[], permission: CalendarSharePermission) => void;
}

const permissionDescription: Record<CalendarSharePermission, string> = {
  freebusy: "Solo verá cuándo estás ocupado, sin detalles de los eventos.",
  details: "Podrá ver los títulos y descripciones de tus eventos.",
  edit: "Podrá editar y cancelar eventos existentes."
};

export function ShareCalendarModal(props: Props) {
  const [query, setQuery] = useState("");
  const [selectedUsers, setSelectedUsers] = useState<string[]>([]);
  const [permission, setPermission] = useState<CalendarSharePermission>("details");
  const [userError, setUserError] = useState("");
  const [checkingUser, setCheckingUser] = useState(false);
  const previousDialog = useRef({ open: props.open, calendar: props.calendar });

  useEffect(() => {
    const shouldInitialize = props.open
      && (!previousDialog.current.open || previousDialog.current.calendar !== props.calendar);
    previousDialog.current = { open: props.open, calendar: props.calendar };
    if (!shouldInitialize) return;
    setQuery("");
    setSelectedUsers(props.initialUsers);
    setPermission(props.initialPermission);
    setUserError("");
    setCheckingUser(false);
  }, [props.open, props.calendar, props.initialUsers, props.initialPermission]);

  if (!props.open || !props.calendar) return null;

  const availableUsers = props.users
    .filter((user) => user !== props.currentUser && !selectedUsers.includes(user))
    .filter((user) => user.toLocaleLowerCase().includes(query.trim().toLocaleLowerCase()));

  const addUser = async (value: string) => {
    const user = value.trim().toLowerCase();
    setCheckingUser(true);
    setUserError("");
    try {
      if (!await props.validateUser(user)) {
        setUserError("Este usuario no existe o no está registrado.");
        return;
      }
      setSelectedUsers((current) => current.includes(user) ? current : [...current, user]);
      setQuery("");
    } catch (error) {
      setUserError(error instanceof Error ? error.message : "No se pudo verificar el usuario.");
    } finally {
      setCheckingUser(false);
    }
  };

  return (
    <div className="modal-backdrop" onMouseDown={(event) => event.target === event.currentTarget && props.onClose()}>
      <section className="share-modal" role="dialog" aria-modal="true" aria-labelledby="share-modal-title">
        <header>
          <div>
            <h2 id="share-modal-title">Compartir calendario</h2>
            <small>{props.calendarName}</small>
          </div>
          <button className="icon-button" aria-label="Cerrar" onClick={props.onClose}><X size={18} /></button>
        </header>
        <div className="share-modal-body">
          <label htmlFor="share-user-search">Añadir amigos o usuarios</label>
          <div className="share-search">
            <Search size={16} />
            <input
              id="share-user-search"
              value={query}
              onChange={(event) => {
                setQuery(event.target.value);
                setUserError("");
              }}
              placeholder="Buscar usuarios"
              autoComplete="off"
            />
          </div>
          {query && (
            <div className="share-user-options">
              {availableUsers.map((user) => (
                <button key={user} type="button" disabled={checkingUser} onClick={() => void addUser(user)}>
                  <UserPlus size={14} /> {user}
                </button>
              ))}
              {userError && <span className="auth-error" role="alert">{userError}</span>}
              {availableUsers.length === 0 && !userError && <span className="empty">No se encontraron usuarios</span>}
            </div>
          )}
          <div className="share-user-chips" aria-label="Usuarios añadidos">
            {selectedUsers.map((user) => (
              <span className="participant-chip" key={user}>
                {user}
                <button
                  type="button"
                  aria-label={`Quitar a ${user}`}
                  onClick={() => setSelectedUsers((current) => current.filter((item) => item !== user))}
                >
                  <X size={13} />
                </button>
              </span>
            ))}
            {selectedUsers.length === 0 && <span className="empty">Aún no has añadido a nadie</span>}
          </div>
          <label htmlFor="share-permission">Permiso para las personas seleccionadas</label>
          <select
            id="share-permission"
            value={permission}
            onChange={(event) => setPermission(event.target.value as CalendarSharePermission)}
          >
            <option value="details">Ver los detalles de los eventos</option>
            <option value="edit">Realizar cambios</option>
            <option value="freebusy">Ver solo disponibilidad (ocupado/disponible)</option>
          </select>
          <p className="share-permission-description">{permissionDescription[permission]}</p>
        </div>
        <footer>
          <button className="subtle-button" onClick={props.onClose}>Cancelar</button>
          <button className="primary-button" onClick={() => props.onSave(selectedUsers, permission)}>Guardar</button>
        </footer>
      </section>
    </div>
  );
}
