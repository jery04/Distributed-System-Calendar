/**
 * ShareCalendarModal script.
 * Provides implementation and supporting behavior for the project.
 */
import { useEffect, useRef, useState } from "react";  // Imports implementation dependencies
import { Search, UserPlus, X } from "lucide-react";  // Imports implementation dependencies
import type { CalendarSharePermission, SharedCalendarId } from "../types/protocol";  // Imports implementation dependencies

interface Props {
  open: boolean;
  calendar: SharedCalendarId | null;
  calendarName: string;
  currentUser: string;
  users: string[];
  initialUsers: string[];
  initialPermissions: Record<string, CalendarSharePermission>;
  validateUser: (user: string) => Promise<boolean>;
  searchUsers: (query: string) => Promise<string[]>;
  onClose: () => void;
  onSave: (users: string[], permissions: Record<string, CalendarSharePermission>) => void;
}

/**

 * Describe what ShareCalendarModal function does.

 */

export function ShareCalendarModal(props: Props) {
  const [query, setQuery] = useState("");
  const [selectedUsers, setSelectedUsers] = useState<string[]>([]);
  const [permissions, setPermissions] = useState<Record<string, CalendarSharePermission>>({});
  const [userError, setUserError] = useState("");
  const [checkingUser, setCheckingUser] = useState(false);
  const [registeredMatches, setRegisteredMatches] = useState<string[]>([]);
  const [searchingUsers, setSearchingUsers] = useState(false);
  const [saveError, setSaveError] = useState("");
  const previousDialog = useRef({ open: props.open, calendar: props.calendar });

  useEffect(() => {
    const shouldInitialize = props.open
      && (!previousDialog.current.open || previousDialog.current.calendar !== props.calendar);
    previousDialog.current = { open: props.open, calendar: props.calendar };
    if (!shouldInitialize) return;
    setQuery("");
    setSelectedUsers(props.initialUsers);
    setPermissions(props.initialPermissions);
    setUserError("");
    setCheckingUser(false);
    setRegisteredMatches([]);
    setSearchingUsers(false);
    setSaveError("");
  }, [props.open, props.calendar, props.initialUsers, props.initialPermissions]);

  useEffect(() => {
    if (!props.open) return;
    const normalizedQuery = query.trim().toLowerCase();
    if (normalizedQuery.length < 3) {
      setRegisteredMatches([]);
      setSearchingUsers(false);
      return;
    }
    let active = true;
    setSearchingUsers(true);
    const timeout = window.setTimeout(() => {
      void props.searchUsers(normalizedQuery)
        .then((matches) => {
          if (active) {
            setRegisteredMatches(matches);
            setSearchingUsers(false);
          }
        })
        .catch(() => {
          if (active) {
            setRegisteredMatches([]);
            setSearchingUsers(false);
          }
        });
    }, 120);
    return () => {
      active = false;
      window.clearTimeout(timeout);
    };
  }, [props.open, query, props.searchUsers]);

  useEffect(() => {
    if (!saveError) return;
    const timeout = window.setTimeout(() => setSaveError(""), 3000);
    return () => window.clearTimeout(timeout);
  }, [saveError]);

  if (!props.open || !props.calendar) return null;

  const normalizedQuery = query.trim().toLowerCase();
  const fallbackUsers = props.users
    .filter((user) => user.toLocaleLowerCase() !== props.currentUser.toLocaleLowerCase())
    .filter((user) => !selectedUsers.some((selected) => selected.toLocaleLowerCase() === user.toLocaleLowerCase()))
    .filter((user) => !normalizedQuery || user.toLocaleLowerCase().startsWith(normalizedQuery));
  const availableUsers = (normalizedQuery ? registeredMatches : fallbackUsers)
    .filter((user) => user.toLocaleLowerCase() !== props.currentUser.toLocaleLowerCase())
    .filter((user) => !selectedUsers.some((selected) => selected.toLocaleLowerCase() === user.toLocaleLowerCase()))
    .filter((user) => !normalizedQuery || user.toLocaleLowerCase().startsWith(normalizedQuery));
  const hasEnoughSearchCharacters = normalizedQuery.length >= 3;

  const submitShare = async () => {
    setSaveError("");
    if (normalizedQuery) {
      if (!hasEnoughSearchCharacters) {
        setSaveError("Escribe al menos 3 letras.");
        return;
      }
      if (selectedUsers.some((user) => user.toLocaleLowerCase() === normalizedQuery)) {
        props.onSave(
          selectedUsers,
          Object.fromEntries(selectedUsers.map((user) => [user, permissions[user] ?? "details"]))
        );
        return;
      }
      try {
        if (!await props.validateUser(normalizedQuery)) {
          setSaveError("No existe un usuario semejante.");
          return;
        }
        const nextUsers = selectedUsers.includes(normalizedQuery)
          ? selectedUsers
          : [...selectedUsers, normalizedQuery];
        props.onSave(
          nextUsers,
          Object.fromEntries(nextUsers.map((user) => [
            user,
            permissions[user] ?? "details"
          ]))
        );
      } catch {
        setSaveError("No se pudo verificar el usuario.");
      }
      return;
    }
    props.onSave(
      selectedUsers,
      Object.fromEntries(selectedUsers.map((user) => [user, permissions[user] ?? "details"]))
    );
  };

  const addUser = async (value: string) => {
    const user = value.trim().toLowerCase();
    if (user === props.currentUser.toLocaleLowerCase()) {
      setUserError("No puedes añadir tu propio usuario.");
      return;
    }
    if (selectedUsers.some((selected) => selected.toLocaleLowerCase() === user)) {
      setQuery("");
      return;
    }
    setCheckingUser(true);
    setUserError("");
    try {
      if (!await props.validateUser(user)) {
        setUserError("Este usuario no existe o no está registrado.");
        return;
      }
      setSelectedUsers((current) => current.includes(user) ? current : [...current, user]);
      setPermissions((current) => ({ ...current, [user]: current[user] ?? "details" }));
      setQuery("");
      setSaveError("");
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
                setSaveError("");
              }}
              onKeyDown={(event) => {
                if (event.key === "Enter" && hasEnoughSearchCharacters && availableUsers.length === 1) {
                  event.preventDefault();
                  void addUser(availableUsers[0]);
                }
              }}
              placeholder="Buscar usuarios"
              autoComplete="off"
            />
          </div>
          {hasEnoughSearchCharacters && (availableUsers.length > 0 || userError) && (
            <div className="share-user-options">
              {availableUsers.map((user) => (
                <button key={user} type="button" disabled={checkingUser} onClick={() => void addUser(user)}>
                  <UserPlus size={14} /> {user}
                </button>
              ))}
              {userError && <span className="auth-error" role="alert">{userError}</span>}
            </div>
          )}
          <div className="share-user-chips" aria-label="Usuarios añadidos">
            {selectedUsers.map((user) => (
              <div className="share-user-row" key={user}>
                <span>{user}</span>
                <select
                  aria-label={`Permiso para ${user}`}
                  value={permissions[user] ?? "details"}
                  onChange={(event) => setPermissions((current) => ({
                    ...current,
                    [user]: event.target.value as CalendarSharePermission
                  }))}
                >
                  <option value="details">Ver detalles</option>
                  <option value="edit">Realizar cambios</option>
                  <option value="freebusy">Solo disponibilidad</option>
                </select>
                <button
                  type="button"
                  aria-label={`Quitar a ${user}`}
                  onClick={() => {
                    setSelectedUsers((current) => current.filter((item) => item !== user));
                    setPermissions((current) => {
                      const next = { ...current };
                      delete next[user];
                      return next;
                    });
                  }}
                >
                  <X size={13} />
                </button>
              </div>
            ))}
          </div>
          <p className={`share-permission-description${saveError ? " save-error" : ""}`} role="status" aria-live="polite">
            {saveError
              ? saveError
              : selectedUsers.length === 0
                ? "Aún no has añadido a nadie"
                : "Configura el acceso de forma individual. El permiso afecta únicamente a ese usuario."}
          </p>
        </div>
        <footer>
          <button className="subtle-button" onClick={props.onClose}>Cancelar</button>
          <button
            className="primary-button"
            onClick={() => void submitShare()}
          >
            Guardar
          </button>
        </footer>
      </section>
    </div>
  );
}
