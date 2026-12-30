# 🗓️ SD Calendar UI Guide

This guide follows the order of the screenshots in the user flow. The
screenshots show the interface in Spanish; the descriptions below explain the
visible controls and implemented behavior in English.

## 1. 🔐 Sign up and sign in

![Sign-up screen with username, password, and password-visibility control](../ui/ui-screenshots/login%20screen.png)

The **SD Calendar** brand identifies the application. The card has two modes:

- **Sign up** creates a new account. The username must be unique, contain
  between 3 and 32 characters, begin with a letter or number, and use only
  letters, numbers, periods, hyphens, or underscores. The password must be at
  least 8 characters long.
- **Sign in** authenticates an existing account. Enter the same username and
  password; the sign-up minimum of 8 characters does not apply in this mode.
- **Unique username** is the name used to identify the account. The browser
  may suggest one that has been used before.
- **Password** is required and is masked with dots while typing. It accepts up
  to 256 characters.
- The **eye icon** does not act as a persistent toggle: press and hold it to
  reveal the password. When you release the button, move the pointer away, or
  cancel the press, the password is hidden again.
- **Create account** or **Go to calendar** submits the form for the selected
  tab. While the request is processing, the button asks you to wait; if it
  fails, a message appears on the card.

## 2. 🗓️ Calendar overview

![Weekly view showing events, statuses, availability, and invitations](../ui/ui-screenshots/preliminary%20view.png)

The main area organizes events by date and time. In the top bar, **Today**
returns to the current date; the arrows navigate the calendar, and the title
shows the visible period. The view selector, theme, and account are described
in the following sections. The **Online / Offline** indicator shows the
connection status with the service.

The left panel contains shortcuts and filters; this section only identifies
where they are. Their full behavior is covered in section 6.

Colors help distinguish an item's type and origin, but they do not all mean
the same thing:

- Personal events are usually green; proposed or pending meetings use blue
  shades, and a confirmed meeting uses a more solid blue.
- An item from a shared calendar may use the distinctive color of the person
  who shared it. Different colors distinguish friends; by themselves, they do
  not indicate whether someone accepted an invitation.
- An event assigned to a custom layer also has a side stripe in that layer's
  color. The stripe identifies the selected category even if the background
  is colored by status or shared-calendar origin.
- Availability blocks show whether someone is busy or free when that
  information is permitted. If availability is hidden, it is shown as
  undefined rather than revealing a schedule.
- A dashed blue border marks a meeting invitation awaiting a response; it is
  also used for meetings that remain in the proposed state. For an invitation,
  it means that no response has been submitted yet, not necessarily that it
  has never been opened.
- Canceled items appear without their normal background and are struck
  through. Expired and unconfirmed items are dimmed and struck through to
  distinguish them from active items. The left panel controls whether they
  are shown.

Select an event to open its details; select an empty time slot to start
creating an event.

## 3. 👀 Change the calendar view

![Day view showing a single day and a time scale](../ui/ui-screenshots/day%20layout.png)

Open the selector in the top bar — it shows **Day** in the screenshot — to
change how the same events are arranged:

- **Day** shows one date on a time scale.
- **Week** shows seven columns, one for each day, with their schedules.
- **Month** shows a monthly grid with summarized events.
- **Year** shows the months; from this view, you can open a month or select a
  day.
- **Agenda** presents events as a date-ordered list.

Changing the view changes the presentation; it does not create, move, or
delete events. In Day and Week views, you can select an empty interval to
start an event; the drag gesture is described in section 9.

## 4. 🔎 Find an event

![Event search results showing event titles, descriptions, type icons, and shared-calendar owners](../ui/ui-screenshots/event%20finder.png)

The search field sits next to the calendar-view selector in the top bar. Type
part of an event's title or description to find matching events available to
you. Matching ignores capitalization and accents, and leading or trailing
spaces in the query are ignored. Results appear below the field while it is
focused; if nothing matches, the list says **No se encontraron eventos**.

Each result shows the event title and description; missing values appear as
**Evento sin título** or **Sin descripción**. The icon identifies the event
type: the **person** icon means a personal event, and the **two-person** icon
means a group meeting. A colored, outlined username badge identifies the
owner of a shared event; its color distinguishes that person, not their
invitation response. The badge is omitted for your own events.

Select a result to open its details; the search field is then cleared and the
results close. The **X** in the search field clears the query, **Escape**
closes the results, and clicking outside the search closes them.

## 5. 🌗 Switch between light and dark mode

![Day view in light mode](../ui/ui-screenshots/light%20day.png)

The **sun** or **moon** button in the top bar switches between light and dark
mode. The icon shows the available action: in dark mode, the sun switches to
light mode; in light mode, the moon switches back to dark mode. This changes
the appearance of the entire interface, not the calendar content, and the
preference is saved in that browser.

## 6. 🧭 Everything you can do in the left panel

<table>
<tr>
<td valign="top" width="270">
<img src="../ui/ui-screenshots/left%20panel.png" width="250" alt="Left panel with mini calendar, layers, friends, and invitations">
</td>
<td valign="top">

<p>The panel organizes calendar navigation and visibility. From top to bottom, its controls are:</p>
<ul>
<li><strong>Create:</strong> opens the personal event and group meeting options. Choosing a type and creating an event from the grid are explained in more detail in section 9.</li>
<li><strong>Mini calendar:</strong> the arrows change the month, and selecting a date moves the main view to that day. Dimmed dates belong to the previous or next month; the selected date and current day are highlighted.</li>
<li><strong>Default layers:</strong>
  <ul>
  <li><strong>My personal calendar</strong> shows or hides the current user's personal events.</li>
  <li><strong>Group meetings</strong> shows or hides group meetings available to that user.</li>
  </ul>
  Unchecking a layer only hides it from the view; it does not delete events. Default layers cannot be deleted.
</li>
<li><strong>Custom layers:</strong> the screenshot shows <em>Health</em> and <em>Hobbies</em>. These are additional categories created by the user to classify events. Each has its own color, a checkbox to show or hide it, a share button, and a delete button. Deleting a layer requires confirmation and removes it from the list; it is not a command to bulk-delete all events.</li>
<li><strong>+</strong>, next to Layers, opens the form for creating a custom layer. Its screen and fields are described in section 7.</li>
<li><strong>Show canceled / expired:</strong> controls whether these items are included in the view. Turning it off hides them; it does not change an event's saved status.</li>
<li><strong>Friends:</strong> each person has a distinct color. Marking a friend as visible allows shared-calendar information to appear according to the permission granted; unchecking the friend hides it. The row label shows <em>Visible</em> or <em>Hidden</em>. The color distinguishes the person; it does not indicate whether they accepted an invitation.</li>
<li><strong>Search friends</strong> (magnifying glass) opens a username filter. The list narrows as you type; close the search with the X.</li>
<li><strong>Invitations:</strong> the counter includes pending group-meeting and shared-calendar invitations. A meeting invitation opens its details so you can review and respond. A calendar invitation lets you accept or decline access; after accepting, the calendar appears under Friends, subject to the permission granted.</li>
</ul>
<p>The layer share buttons open per-person permissions; section 8 explains each option.</p>

</td>
</tr>
</table>

## 7. 🎨 Create a custom calendar or layer

![Dialog for creating a layer with a name and color selector](../ui/ui-screenshots/create%20calendar.png)

The **+** button next to Layers opens **New calendar**. This layer groups
events by topic — for example, work, health, or hobbies — and distinguishes
them visually without mixing them with other categories.

- **Name** identifies the layer in the list and in the event form's calendar
  selector. A name is required to enable creation.
- **Color** offers six swatches. The selected one is marked; its color
  identifies the layer and appears as a side stripe on events assigned to it.
- **Cancel** closes the dialog without creating the layer.
- **Create calendar** adds the layer to the list. You can then toggle its
  visibility, share it, or delete it from the left panel.

A layer is not an event by itself: it is a category to which personal events
or meetings can be assigned.

## 8. 🤝 Share a calendar

![Share dialog with recipients and individual permissions](../ui/ui-screenshots/share%20calendar.png)

The share button on a calendar opens a dialog showing the name of the layer
being shared. You can share a personal calendar, a group-meetings calendar, or
a custom layer.

- **Add friends or users / Search users** searches registered accounts. Enter
  at least three characters to get results. You cannot add your own account.
- Each added user appears in a separate row with their own permission
  selector:
  - **View details** allows access to details authorized by the calendar and
    the event's visibility settings. A private event may still hide its title
    or description.
  - **Make changes** allows edits within the application's authorization
    rules; it does not grant administrative control of the owner's account.
  - **Availability only** reveals whether a time slot is busy or free, not the
    event title or description.
- The **X** on a row removes that person from the list to be saved. To revoke
  an existing permission, save the change.
- **Save** sends invitations to new recipients or updates existing access.
  Permissions are configured individually, not as one global permission for
  everyone.
- **Cancel** or the X at the top closes the dialog without saving pending
  changes.

Recipients must accept an invitation before they can see the calendar under
Friends. Section 15 explains how to respond.

## 9. 🖱️ Choose an event type and select a time

![Create menu with personal event and group meeting options](../ui/ui-screenshots/event%20selector.png)

The **Create** button opens two options:

- **Personal event** opens the form for an event belonging to the current
  user.
- **Group meeting** opens the form for inviting participants and deciding how
  the meeting is confirmed.

You can also start from the grid: in **Day** or **Week** view, click an empty
time cell to open the creation form with a one-hour starting interval. Press
and hold the primary mouse button, then drag up or down to select the desired
interval; releasing the button opens the form with that start and end time.
You can adjust them before saving. In other views, use the Create button.

Clicking an existing block opens its details. This differs from clicking an
empty slot: an existing block can be viewed or responded to, while an empty
slot starts a new event.

## 10. ✍️ Create a personal event

![Personal event form with calendar, time, visibility, and availability](../ui/ui-screenshots/add%20personal%20event.png)

The **Personal event** tab contains these fields:

- **Title**: the event's name. It cannot be empty.
- **Description**: optional context or instructions.
- **Custom calendar (optional)**: leave the event without an additional layer
  or assign it to one of the layers you created. The layer helps organize and
  distinguish the event; if it is hidden, the selector marks it as hidden and
  you can turn its visibility on later from the panel.
- **Start** and **End**: the event's local date and time. The end must be
  later than the start. If you started from a cell or dragged across the grid,
  these values are prefilled and can be changed.
- **Visibility**:
  - **Public** allows event details to be shared with users who have
    permission to view details.
  - **Private** limits exposure of the event details; others may only see
    information allowed by their access level, such as availability, instead
    of the title and description.
- **Availability**:
  - **Busy** blocks that interval in availability queries.
  - **Free** indicates that the user remains available during the event.
- **Hide availability, others won't see whether you are busy** prevents
  others from learning whether the user is busy during that interval. Shared
  views may show availability as undefined.
- A conflict warning indicates that the time overlaps a busy block or that
  availability could not be checked. It is a warning; final validation takes
  place when saving.
- **Save** creates the event or saves changes when editing it. **Cancel** or
  the X discards the form changes.

## 11. 👥 Create a group meeting

![Meeting form with location, participants, and confirmation rule](../ui/ui-screenshots/add%20meeting%20event.png)

The **Title**, **Description**, **Custom calendar**, **Start**, and **End**
fields have the same purpose as in a personal event (section 10). A meeting
also has:

- **Location**: the meeting place or reference, such as a room.
- **Participants / Add participants** opens the search dialog. Search
  registered users by name; enter at least three characters. Selecting a user
  adds them as a participant, and the X on their tag removes them. You cannot
  invite yourself or add duplicate participants. At least one participant is
  required to save.
- **Confirmation** sets the rule used to decide the proposal's outcome:
  - **Everyone must accept** requires every participant to accept.
  - **Majority** uses the majority of responses.
  - **Quorum — up to 2** uses the quorum configured by the form, currently
    limited to two participants.
  - **Organizer** leaves the confirmation decision to the organizer.
- The availability warning checks the organizer's schedule and those of the
  added participants. It reports conflicts or a check that could not be
  completed; it does not replace validation when saving.
- **Save** creates or updates the proposal and sends invitations. Responses
  and the selected rule determine whether it remains pending, is confirmed,
  or is not confirmed. **Cancel** and the X discard the edits.

## 12. 🗳️ Review a meeting and vote

![Meeting details with attendance, votes, and organizer actions](../ui/ui-screenshots/vote%20session.png)

The details show the **status**, calendar, **organizer**, **schedule**, and
**Attendance** section. Each participant's response appears next to their
name: **Accepted**, **Declined**, **Maybe**, or **Not voted**.

While the meeting is accepting responses, a participant can choose:

- **Accept** to confirm attendance.
- **Decline** to indicate they will not attend.
- **Maybe** to give a tentative response.
- **Propose another time** to submit an alternative; see section 13.

Depending on the meeting's status, the organizer may also have these actions:

- **Close voting** evaluates responses using the selected confirmation rule.
- **Reopen** reopens a decision that is eligible to be reopened.
- **Edit event** changes the event details and may restart the decision
  process if relevant details change.
- **Cancel meeting** cancels the group meeting; this differs from deleting a
  personal event.

If there are time proposals, the details list each proposal's author and
interval. The organizer can decide on them there; section 14 describes those
controls.

## 13. 🔁 Propose another time

![Form with a new start and end time for proposing a reschedule](../ui/ui-screenshots/reschedule.png)

Selecting **Propose another time** for a pending meeting opens **New start**
and **New end**. The application preloads an alternative based on the
original schedule; you can adjust both fields. The end must be later than the
start.

**Send proposal** records the alternative for the organizer to review. It
does not move the original meeting or confirm attendance. **Accept**,
**Decline**, and **Maybe** remain separate responses.

## 14. 📋 Review time proposals

![List of alternative times with actions to accept or decline them](../ui/ui-screenshots/time%20proposals.png)

Under **Proposed times**, each row shows who suggested the alternative and
the proposed interval:

- **Re-anchor** makes the organizer adopt that interval as the meeting's new
  schedule.
- **Decline proposal** rejects that alternative; it does not cancel the
  entire meeting.

Participants see their own proposals; the organizer can review proposals they
receive. Re-anchoring an alternative is the action that changes the official
meeting time.

## 15. 📩 Respond to a shared-calendar invitation

![Invitation to view a shared calendar with accept and decline options](../ui/ui-screenshots/calendar%20request.png)

The dialog identifies who shared the calendar and explains that accepting
makes it available under **Friends**.

- **Accept invitation** grants access to the calendar with the permission the
  owner configured for that user.
- **Decline** rejects the invitation and does not add the calendar to Friends.
- The X closes the dialog without responding; the invitation remains pending.

This screenshot shows an invitation to view a calendar, not a meeting
invitation. Meeting invitations open in the event details and offer the
responses described in section 12.

## 16. 🚪 Sign out

![Account menu showing the user and the sign-out action](../ui/ui-screenshots/logout%20menu.png)

Click the avatar in the upper-right corner to open the account menu. It shows
the active account's username and the last-activity information available in
the session.

**Sign out** ends the browser session and returns to the sign-in screen. It
does not delete the account or remove events saved on the server. To sign in
again, use the **Sign in** tab described in section 1.
