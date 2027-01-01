# el-signal

<p align="center">
  <img src="el-signal.png" alt="el-signal logo" width="180">
</p>

An experimental [Signal](https://signal.org/) client for Emacs. Keep the official app on your phone as your primary device. Emacs runs a Rust helper as a linked device using [Presage](https://github.com/whisperfish/presage). This project is unofficial and has not been independently audited. Use a test account first.

## Preview the interface

Run `make demo` to open a separate Emacs with a sample conversation and a draft. It works offline without the Rust helper or an account. Use `make demo EMACS="emacs -nw"` for a terminal preview.

![Opening Anna’s conversation from the inbox and typing “See you tomorrow!” in terminal Emacs](./screenshots/preview.gif)


The `*Signal*` inbox shows recent conversations. In graphical Emacs with PNG support, contact photos and group icons appear before the names. Click a row or use `n`, `p` and `RET` to open the chat below the overview. Press `C-c C-b` to focus the overview while keeping the chat visible. Opening another conversation reuses the lower window and preserves each draft. Short windows show one buffer at a time.

Signal uses your default Emacs fonts and inherits colors from the active theme, including when you switch themes with a chat open. Use `M-x customize-group RET el-signal` to customize individual faces. The status line shows **E2EE** only while connected. The offline preview cannot send messages.

The mode line shows a blue Signal icon and the total number of unread messages across chats. Opening a chat clears its count. The indicator disappears at zero. Terminals and displays without SVG support show text such as `Signal 3`. Set `el-signal-mode-line` to nil to hide it.

## Start a session

Use Emacs 29 or newer with native JSON support, recent stable Rust and Cargo, Git, Make, a C/C++ toolchain, CMake, pkg-config, OpenSSL development headers, and protoc. The initial build fetches the Git and crates.io dependencies recorded in `Cargo.lock`. The intended platforms are macOS and Linux.

From this checkout run `make run`. This builds the helper and starts Emacs with your usual configuration and theme. For terminal Emacs use `make run EMACS="emacs -nw"`. Give the QR code enough space to display without clipping.

1. Choose a separate, strong database passphrase. You will need it on every restart. The helper allows three attempts per session. There is no passphrase recovery.
2. In the official app open **Settings → Linked Devices → Link a new device**. Scan only the code shown in your own Emacs session. See [Signal's linking instructions](https://support.signal.org/hc/en-us/articles/360007320551-Linked-Devices).
3. Choose **Don't Transfer** if offered. This client synchronizes contacts and groups and builds local history starting at link time. Previous phone history cannot be imported.
4. Wait for **Connected**. Press `c` and select **Note to Self** to try messaging. The inbox lists recent activity, so it may be empty initially.

## Set up with `use-package`

el-signal runs the release build of its Rust helper from its own directory. The first `M-x el-signal` offers to compile it with `cargo build --release --locked`, which takes a few minutes, and starts once the build finishes. After an update changes the Rust source, it offers to rebuild. Run `M-x el-signal-build` to build at any time, or `make release` in the checkout. You need Rust's `cargo`, on `exec-path` or in `~/.cargo/bin`.

From a checkout, replacing `~/workspace/el-signal/` with your checkout directory:

```elisp
(use-package el-signal
  :ensure nil
  :load-path "~/workspace/el-signal/"
  :commands (el-signal el-signal-link el-signal-build))
```

To install from git with `use-package :vc` (Emacs 30 or later) and build during installation:

```elisp
(setq package-vc-allow-build-commands '(el-signal))

(use-package el-signal
  :vc (:url "<repository URL>" :shell-command "cargo build --release --locked")
  :commands (el-signal el-signal-link el-signal-build))
```

Emacs runs build commands only for packages listed in `package-vc-allow-build-commands`. Without that line, the first `M-x el-signal` offers to build instead.

Evaluate the block or restart Emacs, then run `M-x el-signal`. On first use, follow the [linking steps above](#start-a-session). To use a helper built elsewhere, set `el-signal-program` to its path.

## Upgrading an existing checkout

Keep the four `el-signal*.el` files together and use the helper from the same checkout. Run `make release` and restart Emacs after an update. This version requires helper protocol 3. Emacs checks it before asking for a passphrase. Rebuild the helper and reload all four Lisp files together.

The first successful unlock upgrades the encrypted message tables in a transaction. The new key combines conversation, author and timestamp so that group messages sent in the same millisecond stay distinct. Allow enough free space to rebuild the message table. The upgrade preserves existing unread entries and feedback. Older helpers cannot safely write to the upgraded database. Supporting disappearing messages changes the tables once more. Older versions of the helper refuse to open an upgraded database.

If Emacs offers to move a legacy device, the helper locks the source and renames the whole directory, including SQLite journals and any encrypted archives. The destination must be absent or empty and on the same filesystem. If the move fails, the original directory stays in place. Set `el-signal-data-directory` to that location to continue using it there.

## Manual setup

If you don't use `use-package`, add this to your init file using your checkout path.

```elisp
(add-to-list 'load-path (expand-file-name "~/workspace/el-signal/"))
(require 'el-signal)
```

Run `M-x el-signal` to start or return to the inbox. The helper uses a private subprocess pipe and runs while Emacs is open. Closing the inbox alone leaves the session running. The helper reconnects and receives queued updates before enabling sends.

## Commands

| Where | Key or command | Action |
|---|---|---|
| Inbox | `n`, `p`, `RET` | Move and open a conversation |
| Inbox | `c`, `g` | Choose a contact or group, refresh the local list |
| Inbox | `C` | Create a group |
| Group info | `e` | Edit group details, image or membership |
| Inbox or chat | `i` in the inbox, `C-c i` in a chat | Show contact or group details |
| Info | `a` | Open the full-size contact photo or group image |
| Info | `g`, `q` | Refresh local details, close and return |
| Chat | `RET`, `C-c C-c` | Insert a newline, send the draft |
| Chat | `C-c C-b`, `C-c C-p` | Focus the overview, load 50 older messages |
| Chat | `C-c C-s` | Find up to 100 local matches in this conversation |
| Chat | `C-c C-a`, `C-c C-d` | Attach a file to the next send, save an attachment at point |
| Message | `C-c C-r`, `C-c C-e` | Reply or edit, then send with `C-c C-c` |
| Chat | `C-c C-k` | Cancel the pending action and keep the draft text |
| Message | `M-x el-signal-react`, `M-x el-signal-delete` | React or request deletion of your message for everyone |
| Group chat | `C-c p` | Create a poll |
| Poll | `C-c v`, `C-c x` | Vote or change your vote, end your own poll |
| Session | `M-x el-signal-disconnect` | Stop the helper and clear the chat buffers |
| Session | `M-x el-signal-unlink` | Revoke this linked device and archive its encrypted data |

Use `M-x el-signal-info` for the current chat or inbox row. Use `C-u M-x el-signal-info` to choose any synchronized contact or group, including those without recent messages. Looking up details from the inbox leaves messages unread.

The view shows what this device has synchronized. Contact details include the service ID, phone number, profile, verification status and shared groups when available. Group details include the description, permissions, members and their roles and labels, pending invitations and join requests. Both views show the disappearing message timer, unread count and time of the last message. The lookup uses local data only. Private keys and group invite passwords stay out of the view.

In graphical Emacs, press `a` or click the avatar in Info to open it at its original size. If the thumbnail hasn't loaded, click **View avatar**. Opening the image can download it from Signal. Press `q` to return to Info.

**Create a group.** While connected, press `C` in the inbox or run `M-x el-signal-create-group`. Enter a name, select contacts one at a time and choose **Done**. You can add a description and image before confirming. You become the admin. Members can edit details and add people. Invite links start disabled. Contacts without an available profile credential receive a pending invitation. Use `c` to reopen a group before it has any messages.

**Edit a group.** Press `i` on its inbox row or `C-c i` in the chat, then `e` in Group Info. Choose a change and confirm. Group permissions control who can rename the group, edit or clear its description, set or remove its image and add members. Admins can also remove members, change other members’ admin roles and revoke pending invitations. If the group changed on another device, review the refreshed details before trying again.

Names allow up to 32 characters and descriptions up to 480. Choose a local JPEG, PNG, GIF or WebP up to 25 MiB. The helper crops the center to a square and uploads an encrypted still JPEG up to 512 × 512 pixels. If a request times out or notifications fail, check the group on your phone before retrying.

For voice notes and audio attachments up to 25 MiB, activate **▶ Play** or **■ Stop** with RET or a click in graphical or terminal Emacs. Activate **1×** beside Play or Stop to choose **0.5×, 1×, 1.5×, 2×, 2.5× or 3×** for that clip. The chat remembers the choice until you close its buffer. Changing speed during playback resumes near the current position without downloading again. While a clip plays or is paused, a progress bar below it shows elapsed and total time. With `ffmpeg` installed, the bar becomes a waveform of the clip's loudness, and the part not yet played is dimmed. Click a point on the bar, or move to it and press RET, to jump there. Total time and seeking need `ffprobe`, which comes with FFmpeg.

Playback requires FFmpeg’s `ffplay` on Emacs’s `exec-path`. Only one clip plays at a time. Play downloads a plaintext copy into a private temporary directory. The client removes it on completion, cancellation, failure, chat buffer deletion or normal Emacs exit. A crash can leave temporary files behind.

In graphical Emacs with PNG support, open chats automatically fetch JPEG, PNG, GIF and WebP attachments up to 8 MiB once connected. The helper generates previews up to 320 × 240 pixels, one at a time per chat. Emacs can animate GIFs when GIF support is available. With FFmpeg installed it can also preview MP4 attachments marked as looping GIFs. Conversion uses a private temporary plaintext file that is removed when conversion ends. If a preview fails, click **Retry image** to try again. Click a thumbnail or **Open original** to open the original file at 100% in a separate Emacs Image mode buffer. Supported images up to 25 MiB can open even without a thumbnail. Press `q` to close it and return to your chat. Use **Save attachment** to save a copy. The save button and `C-c C-d` also work in terminal Emacs and when a preview fails.

When an edit arrives before its original, the encrypted database holds the newest eligible edit for that conversation, author and timestamp. Pending edits stay out of history and unread counts. The helper keeps up to 1,024 pending edits, ignores entries older than seven days and cleans them up on startup and when queuing new edits. A deletion or an excluded original clears its pending edit.

In a group, press `C-c p` to enter a question and 2–10 options. Press RET on a blank option to finish, choose whether to allow multiple answers, then confirm. Each option shows its vote count and `[x]` marks your choices. Press `C-c v` on the poll to vote. For multiple answers, toggle the choices and select **Submit**. Choose **Withdraw vote** to clear your vote. The creator can close the poll with `C-c x`. Results stay visible after closing. Polls cannot be edited.

Replies show the original sender and a short excerpt from local history. Edits update the excerpt. Deleted or missing originals show **Original unavailable**. Reactions appear beneath the message, with a count for repeated emoji. Press `C-c ;` (or `M-x el-signal-react`) on a message to add, change or remove your reaction. Press `C-c :` to insert an emoji into the draft. Both open a picker that searches every emoji by name, with recent picks and `el-signal-quick-emoji` listed first. You can also type or paste an emoji at the prompt.

Outgoing messages show **✓ Sent**, **✓✓ Delivered** or **✓✓ Read** as receipts arrive. Group chats show recipient counts. The delivered count includes readers. The encrypted database retains reactions and receipts across sessions. Older messages keep their existing reply markers and reaction entries because those records lack the original references.

If Emacs warns that an incoming message could not be saved, check the phone. Signal may already have acknowledged the message, so reconnecting may not restore it.

A successful send means the helper completed the send operation. Delivery to every recipient is not guaranteed. If a send fails or times out, check your phone before manually retrying. Unread counts persist in the encrypted device database. Opening a conversation clears its count locally, independently of phone read state and outgoing read receipts. Upgrades from versions without unread tracking treat pre-existing messages as read. Direct-chat typing and read indicators respect the synchronized account settings. Outgoing indicators are opt-in through `el-signal-send-typing` and `el-signal-send-read-receipts`. Typing stops after three seconds of inactivity, on send, or when the chat buffer closes. With receipts enabled, opening a chat covers all unread direct messages, including those outside the loaded history page. Pending receipts survive restarts in the encrypted database. The helper retries failed deliveries up to eight attempts. Turning off `el-signal-send-read-receipts` discards queued receipts when the helper receives the change or at the next unlock. A receipt already being sent may still arrive. The helper also checks the synchronized Signal setting before sending each batch. Use `M-x customize-group RET el-signal` for those settings, the mode-line count, and optional generic notifications on systems with a compatible notification service.

## Privacy and limits

- SQLCipher protects the local device database. Its directory is `el-signal-data-directory`. By default that is `el-signal/` in no-littering's `var/` directory when no-littering is loaded, otherwise `~/.emacs.d/var/el-signal/`. Earlier versions used `~/Library/Application Support/el-signal/` on macOS and `$XDG_DATA_HOME/el-signal/` (normally `~/.local/share/el-signal/`) on Linux; on first start el-signal offers to move an existing device from there. The helper refuses a directory other users can open. Only one helper may open a device at a time. Exclude the directory from git, backups that may be restored over it and file sync: running an older copy of the database breaks Signal sessions.
- Decrypted messages exist in Emacs and Rust memory. Whenever the helper stops, for any reason, Emacs discards the conversation list, unread counts and chat buffers, including unsent drafts. The next unlock restores saved messages and unread counts. Unsent drafts are lost. Chat buffers disable backups, autosave and undo. Other packages, clipboard tools, terminal scrollback and screenshots may still capture plaintext. Keep QR codes private. Presage may fetch URLs for previews when the account has link previews enabled.
- Disappearing messages are stored in the encrypted database until their time is up, then removed from the database, the inbox and open chats. Your own messages count down from sending, others from when you first read them on any linked device. Reading a timed message in Emacs therefore tells your other devices, which also mark it as read. This synchronization is separate from optional read receipts to the sender. For out-of-order delivery, the helper keeps up to 4,096 unmatched read records, pruned after seven days at startup and when new unmatched reads arrive. Each message header shows the time left, and the mode line shows the chat's timer. Change the timer on your phone.
- Messages cannot be removed while the helper is not running. Those that ran out in the meantime are deleted at the next unlock, before anything is shown. Saved attachments, copied text and drafts you have changed are not removed. A deletion record keeps the conversation identifier, timestamp and author to prevent a late copy from restoring the message.
- A new link may lack timer information until a message or timer update arrives. Confirm the conversation settings on your phone before sending. View-once messages are excluded from history. Previews are cached in memory in the chat buffer and released when the message changes or the buffer is killed. Saving an attachment explicitly creates a plaintext file. Choose a new path. Attachments are limited to 25 MiB per file and inline previews to 8 MiB. The helper bounds these downloads during transfer, allowing for Signal padding and encryption overhead. Automatic long-text downloads have a 1 MiB limit and a 15-second timeout. When one fails, the helper warns you and keeps the inline excerpt and attachment. Check the full message on the phone. The helper caps avatar downloads at 10 MiB. Saved files are never launched automatically.
- The chat picker includes synced contacts, direct conversations with local history and current groups. The client relies on synchronized membership and blocks sending if a newer group revision is observed but cannot be loaded. Calls, stories, group invite link management, join request moderation and phone history import are unavailable.
- Presage checks for changed identity keys during messaging, but account storage sync can replace keys. Verify safety numbers on your phone before sensitive conversations. If decryption or delivery fails, check connectivity, linked devices and safety numbers in the official app. If authorization is lost, revoke the old device on the phone, disconnect Emacs and move the whole device directory to a secure backup before linking again. Unlinking from Emacs keeps an encrypted archive under `unlinked-*`. Revocation does not erase prior local copies.

## Verification

Run `make test` or `make check` for the locked build, formatting, Clippy, Rust tests, warning-free Lisp byte compilation and ERT. Before a release, run `make release-check` to include the optimized build and verify its handshake with Emacs. Tests use disposable directories and do not require a Signal account.

For live acceptance, link a test account and restart Emacs to verify that the second session needs only the passphrase. Check both directions with Note to Self, a consenting contact and an existing test group. Verify phone sends appear once, incoming edits and deletions update the buffer, an interrupted send retains its draft, and reconnect drains queued messages. Also check the following on the test account.

- Send a long message, open an image, play a voice note and save an attachment.
- Change a conversation timer on the phone without sending a message. Check the mode line, timed messages in both directions, reads on each device and expiry while Emacs is closed or the computer is asleep.
- With receipts enabled, read while offline and reconnect. Repeat with receipts disabled before reconnecting and check that the contact receives no queued read receipt.
- Create a test group with a consenting contact and an image. Verify the invitation on the phone, rename the group, change and clear its image and description, and check that a second device sees the changes. Test role changes and member removal.
- Leave a test group from the phone and verify that the old chat is hidden and sending is blocked.
- Unlink explicitly and confirm that the device disappears from the phone.

## License

Licensed under AGPL-3.0-only. See [LICENSE](./LICENSE) for the full terms.
