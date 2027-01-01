;;; el-signal.el --- Linked Signal client for Emacs  -*- lexical-binding: t; -*-

;; Copyright (C) 2026 el-signal contributors
;; SPDX-License-Identifier: AGPL-3.0-only

;; Version: 0.1.0
;; Package-Requires: ((emacs "29.1"))

;;; Commentary:
;; An experimental Signal client that runs a Rust helper as a linked
;; device.  Run M-x el-signal; it offers to build the helper on first use.
;; Use C-c C-c to send a draft and C-c C-b to return to the inbox.

;;; Code:

(require 'button)
(require 'cl-lib)
(require 'image)
(require 'hl-line)
(require 'tabulated-list)
(require 'text-property-search)
(require 'subr-x)
;; Also support loading this file directly from a checkout with -l.
(eval-and-compile
  (let ((load-path (cons (file-name-directory (or load-file-name buffer-file-name default-directory))
                         load-path))
        (load-prefer-newer t))
    (require 'el-signal-protocol)
    (require 'el-signal-audio)
    (require 'el-signal-media)))
(declare-function notifications-notify "notifications" (&rest params))
(declare-function emoji--init "emoji" (&optional force inhibit-adjust))
(defvar emoji--names)

(defgroup el-signal nil "Signal messaging." :group 'applications)
(defcustom el-signal-program nil
  "Local path or executable name of the Rust helper.
When nil and el-signal is installed from source, use the release
build in its directory, offering to build it with cargo when it is
missing or older than the source.  Otherwise use el-signal-rs on
`exec-path'."
  :type '(choice (const :tag "Release build or el-signal-rs on exec-path" nil)
                 (string :tag "Path or executable name")))
(defcustom el-signal-data-directory nil
  "Private directory for the encrypted Signal device database.
When nil, use \"el-signal/\" in `no-littering-var-directory' if the
no-littering package is loaded, else in \"var/\" under
`user-emacs-directory'.  Keep it out of synced or version-controlled
folders: running an old copy of the database breaks Signal sessions."
  :type '(choice (const :tag "Emacs var directory" nil) directory))
(defcustom el-signal-mode-line t
  "Display the number of unread Signal messages in the mode line."
  :type 'boolean)
(defcustom el-signal-send-typing nil
  "Send typing indicators for direct messages if enabled on the account."
  :type 'boolean)
(defcustom el-signal-send-read-receipts nil
  "Send read receipts for newly viewed direct messages if enabled on the account."
  :type 'boolean)
(defun el-signal--receipt-preference-changed (_symbol value operation where)
  "Propagate global read receipt changes to the current session."
  (when (and (eq operation 'set) (null where)
             (member el-signal--status '("Syncing" "Connected" "Reconnecting"))
             (process-live-p el-signal--process))
    (el-signal--receipt-policy value)))

(add-variable-watcher 'el-signal-send-read-receipts #'el-signal--receipt-preference-changed)

(defcustom el-signal-quick-emoji '("👍" "❤️" "😂" "😮" "😢" "😡")
  "Emoji offered first when picking a reaction or inserting an emoji."
  :type '(repeat string))
(defcustom el-signal-notify nil
  "Request a generic desktop notification for unread messages."
  :type 'boolean)

(defvar el-signal--chats (make-hash-table :test 'equal))
(defvar el-signal--buffers (make-hash-table :test 'equal))
(defvar el-signal--unread (make-hash-table :test 'equal))
(defvar el-signal--indicator nil)
;; Allow the mode line to render the image and face on this internal string.
(put 'el-signal--indicator 'risky-local-variable t)
(defconst el-signal--inbox "*Signal*")
(defconst el-signal--qr "*Signal Link*")
(defvar el-signal--inbox-buffer nil)
(defvar el-signal--qr-buffer nil)
(defvar el-signal--info-buffer nil)

(defun el-signal--current-inbox ()
  "Find the session inbox even when the user has renamed its buffer."
  (let ((buf (if (buffer-live-p el-signal--inbox-buffer)
                 el-signal--inbox-buffer
               (get-buffer el-signal--inbox))))
    (when (and buf (with-current-buffer buf (derived-mode-p 'el-signal-inbox-mode)))
      buf)))

(defvar-local el-signal--chat nil)
(defvar-local el-signal--messages nil)
(defvar-local el-signal--history-before nil
  "Oldest timestamp reached by paging, independent of search and live events.")
(defvar-local el-signal--composer nil)
(defvar-local el-signal--draft-face nil)
(defvar-local el-signal--sending nil)
(defvar-local el-signal--action nil)
(defvar-local el-signal--action-label nil)
(defvar-local el-signal--last-typed 0)
(defvar-local el-signal--refreshing-cutoff nil)
(defvar-local el-signal--typing-stop-timer nil)
(defvar-local el-signal--typing nil)
(defvar-local el-signal--typing-timer nil)
(defvar-local el-signal--delivery nil)

(defun el-signal--private ()
  (setq-local buffer-auto-save-file-name nil
              make-backup-files nil
              auto-save-default nil
              create-lockfiles nil
              buffer-offer-save nil
              buffer-save-without-query nil
              desktop-save-buffer nil
              buffer-undo-list t)
  (when (boundp 'undo-tree-auto-save-history)
    (setq-local undo-tree-auto-save-history nil)))

(defun el-signal--close-qr ()
  (when (buffer-live-p el-signal--qr-buffer)
    (kill-buffer el-signal--qr-buffer))
  (setq el-signal--qr-buffer nil))

(defun el-signal--show-qr (rows)
  (unless (buffer-live-p el-signal--qr-buffer)
    (setq el-signal--qr-buffer (generate-new-buffer el-signal--qr)))
  (pop-to-buffer el-signal--qr-buffer)
  (special-mode)
  (el-signal--private)
  (setq-local truncate-lines t)
  (let* ((inhibit-read-only t)
         (width (+ 8 (length (car rows))))
         (blank (make-string width ?0))
         (margin (make-list 4 blank))
         (grid (append margin (mapcar (lambda (s) (concat "0000" s "0000")) rows)
                       margin)))
    (erase-buffer)
    (insert "Signal on your phone → Settings → Linked Devices → Link a new device\n"
            "Scan this code and choose Don't Transfer for history.\n\n")
    (if (and (display-images-p) (image-type-available-p 'pbm))
        (insert-image (create-image
                       (format "P1\n%d %d\n%s\n" width width (string-join grid "\n"))
                       'pbm t :scale 6 :foreground "black" :background "white"))
      ;; Two QR modules per character cell in a terminal.
      (while grid
        (let ((upper (pop grid)) (lower (or (pop grid) blank)))
          (dotimes (x width)
            (insert (propertize
                     (aref [" " "▄" "▀" "█"]
                           (+ (if (= (aref upper x) ?1) 2 0)
                              (if (= (aref lower x) ?1) 1 0)))
                     'face '(:foreground "black" :background "white"))))
          (insert "\n"))))
    (goto-char (point-min))))

(defun el-signal--label (str)
  (replace-regexp-in-string "[[:cntrl:]\u202a-\u202e\u2066-\u2069]+" " " (or str "")))

(defun el-signal--message-position (key)
  (save-excursion
    (goto-char (point-min))
    (when-let* ((match (text-property-search-forward 'el-signal-ts key #'equal)))
      (prop-match-beginning match))))

(defun el-signal--time (ts &optional full)
  (if ts (format-time-string (if full "%Y-%m-%d %H:%M" "%m-%d %H:%M")
                             (seconds-to-time (/ (el-signal--timestamp ts) 1000.0)))
    ""))

;; Inherit faces by name so a theme switch also affects open conversations.
(defface el-signal-title
  '((t :inherit font-lock-keyword-face))
  "Conversation title." :group 'el-signal)
(defface el-signal-muted
  '((t :inherit shadow))
  "Date headings and command hints." :group 'el-signal)
(defface el-signal-incoming
  '((t :inherit font-lock-function-name-face))
  "Sender and time of a received message." :group 'el-signal)
(defface el-signal-outgoing
  '((t :inherit success))
  "Sender and time of an outgoing message." :group 'el-signal)
(defface el-signal-body
  '((t :inherit default))
  "Message text and conversation names." :group 'el-signal)
(defface el-signal-selected
  '((t :inherit highlight :extend t))
  "Current row in the Signal inbox." :group 'el-signal)
(defface el-signal-unread
  '((t :inherit success))
  "Unread conversations." :group 'el-signal)
(defface el-signal-composer
  '((t :inherit minibuffer-prompt))
  "Prompt and draft text." :group 'el-signal)

(defvar-local el-signal--avatars nil)
(defvar-local el-signal--avatar-loading nil)
(defvar-local el-signal--title nil)

(defun el-signal--style ()
  ;; No extra `line-spacing': Emacs draws the cursor at the full line
  ;; height, which made it taller than the text.
  (setq-local left-margin-width (if (display-graphic-p) 2 1)
              right-margin-width 1
              display-line-numbers nil
              show-trailing-whitespace nil))

(defun el-signal--chat-name (key)
  (el-signal--label (alist-get 'name (gethash key el-signal--chats))))

(defun el-signal--clear-avatars ()
  (maphash (lambda (_ image) (when (consp image) (image-flush image t)))
           el-signal--avatars)
  (setq el-signal--avatars (make-hash-table :test 'equal)
        el-signal--avatar-loading nil))

(defun el-signal--avatar-prefix (key)
  (if (and (display-images-p) (image-type-available-p 'png))
      (let ((image (gethash key el-signal--avatars)))
        (concat (propertize " " 'el-signal-avatar key
                            'display (if (consp image) image '(space :width (24))))
                " "))
    ""))

(defun el-signal--fetch-avatar (key)
  (let ((buf (current-buffer))
        (cache el-signal--avatars))
    (setq el-signal--avatar-loading key)
    (condition-case nil
        (el-signal--request
         "avatar" `((chat . ,key))
         (lambda (data err)
           (when (buffer-live-p buf)
             (with-current-buffer buf
               (when (eq cache el-signal--avatars)
                 (setq el-signal--avatar-loading nil)
                 (let ((image (and data (not err)
                                   (ignore-errors
                                     (create-image (base64-decode-string data) 'png t
                                                   :ascent 'center :scale 1)))))
                   (puthash key (or image 'missing) cache)
                   ;; Update only the icon, preserving scroll position and selection.
                   (when image
                     (save-excursion
                       (goto-char (point-min))
                       (when-let* ((match (text-property-search-forward 'el-signal-avatar key t))
                                   (pos (prop-match-beginning match)))
                         (with-silent-modifications
                           (put-text-property pos (1+ pos) 'display image))))))
                 (el-signal--load-avatars))))))
      (error (setq el-signal--avatar-loading nil)))))

(defun el-signal--schedule-avatars (window &optional _start)
  ;; Wait for redisplay to finish before consulting `window-end'.
  (when (and (not el-signal--avatar-loading) (display-images-p (window-frame window)))
    (let ((buf (current-buffer)))
      (run-at-time 0 nil
                   (lambda ()
                     (when (and (window-live-p window) (eq buf (window-buffer window)))
                       (with-current-buffer buf (el-signal--load-avatars window))))))))

(defun el-signal--load-avatars (&optional window)
  "Request one uncached photo in the visible part of the inbox."
  (when-let* ((win (or window (get-buffer-window (current-buffer) t)))
              ((not el-signal--avatar-loading))
              ((equal el-signal--status "Connected"))
              ((display-images-p (window-frame win)))
              ((image-type-available-p 'png))
              (end (window-end win t)))
    (save-excursion
      (goto-char (window-start win))
      (let (key)
        (while (and (< (point) end) (not key))
          (let ((chat (tabulated-list-get-id)))
            (when (and chat (not (gethash chat el-signal--avatars)))
              (setq key chat)))
          (forward-line 1))
        (when key (el-signal--fetch-avatar key))))))

(defun el-signal--click-chat (event)
  (interactive "e")
  (mouse-set-point event)
  (el-signal-open-chat))

(defvar-local el-signal--gap nil)

(defun el-signal--pad-composer (window)
  "Put spare vertical space above the input without inserting it into drafts."
  (when (and (window-live-p window) (overlayp el-signal--gap)
             (eq (window-buffer window) (current-buffer)))
    (overlay-put el-signal--gap 'before-string nil)
    (let* ((height (window-body-height window t))
           (used (cdr (window-text-pixel-size window nil nil nil height)))
           (room (- height used (frame-char-height (window-frame window)))))
      (when (> room 0)
        (overlay-put el-signal--gap 'before-string
                     (if (display-graphic-p (window-frame window))
                         (when (> room (frame-char-height (window-frame window)))
                           (concat (propertize " " 'display `(space :height (,room))) "\n"))
                       (make-string room ?\n)))))))

(defun el-signal--draft-changed (beg _end _old)
  (when (and el-signal--composer (>= beg el-signal--composer))
    (el-signal--pad-composer (get-buffer-window (current-buffer)))))

(defun el-signal--rule ()
  (if (display-graphic-p)
      (insert (propertize " " 'display '(space :align-to (- right 1))
                          'face '(:inherit shadow :underline t)))
    (let ((win (get-buffer-window (current-buffer))))
      (insert (propertize (make-string (max 1 (- (window-body-width win) 1)) ?─)
                          'face 'shadow))))
  (insert "\n"))

(defun el-signal--summary (item)
  (el-signal--label (or (alist-get 'summary item) (alist-get 'text item))))

(defun el-signal--receipt-label (item)
  (let* ((value (alist-get 'read item))
         (reads (if (eq value t) 1 (or value 0)))
         (delivered (max reads (or (alist-get 'delivered item) 0)))
         (group (string-prefix-p "group-" (or el-signal--chat ""))))
    (cond ((zerop delivered) " ✓ Sent")
          (group (format " ✓✓ Delivered %d · Read %d" delivered reads))
          ((> reads 0) " ✓✓ Read")
          (t " ✓✓ Delivered"))))

(defun el-signal--insert-reactions (item)
  (let ((counts (make-hash-table :test #'equal)) order)
    (dolist (emoji (alist-get 'reactions item))
      (unless (gethash emoji counts) (push emoji order))
      (puthash emoji (1+ (gethash emoji counts 0)) counts))
    (when order
      (insert (mapconcat
               (lambda (emoji)
                 (let ((n (gethash emoji counts)))
                   (propertize (concat (el-signal--label emoji)
                                       (if (> n 1) (format " %d" n) ""))
                               'face (if (equal emoji (alist-get 'my_reaction item))
                                         'el-signal-outgoing 'el-signal-muted))))
               (nreverse order) "  ") "\n"))))

;; Disappearing messages.  The helper deletes them and reports each one as a
;; change without a message.  Emacs only displays how much time is left.

(defvar el-signal--countdown-timer nil)

(defun el-signal--duration (secs)
  "Format SECS as a short label, rounding up to a whole unit."
  (cond ((< secs 60) (format "%ds" secs))
        ((<= secs 3540) (format "%dm" (ceiling secs 60)))
        ((<= secs 82800) (format "%dh" (ceiling secs 3600)))
        ((zerop (mod secs 604800)) (format "%dw" (/ secs 604800)))
        (t (format "%dd" (ceiling secs 86400)))))

(defun el-signal--time-left (item now)
  "Return the time ITEM has left at NOW, or its whole timer before it starts."
  (if-let* ((end (alist-get 'expires_at item)))
      (let ((left (ceiling (- (/ end 1000.0) now))))
        (if (< left 60) "<1m" (el-signal--duration left)))
    (el-signal--duration (alist-get 'expire_secs item))))

(defun el-signal--countdown-label (item)
  "Return ITEM's countdown for its header, or an empty string."
  (if (not (alist-get 'expire_secs item)) ""
    (unless el-signal--countdown-timer
      (setq el-signal--countdown-timer
            (run-at-time 30 30 #'el-signal--refresh-countdowns)))
    ;; Pad the label so that updates never change the width of the header.
    (concat " · " (propertize (format "⏱ %-3s" (el-signal--time-left item (float-time)))
                              'el-signal-timed t))))

(defun el-signal--stop-countdowns ()
  (when el-signal--countdown-timer
    (cancel-timer el-signal--countdown-timer)
    (setq el-signal--countdown-timer nil)))

(defun el-signal--refresh-countdowns ()
  "Update the time left in visible chats without touching their text."
  (let (found)
    (maphash
     (lambda (_ buf)
       (when (buffer-live-p buf)
         (with-current-buffer buf
           (let ((pos (text-property-any (point-min) (point-max) 'el-signal-timed t)))
             (when pos (setq found t))
             (when (get-buffer-window buf t)
               (with-silent-modifications
                 (while pos
                   (let ((end (next-single-property-change pos 'el-signal-timed nil (point-max))))
                     (when-let* ((key (get-text-property pos 'el-signal-ts))
                                 (item (gethash key el-signal--messages)))
                       (put-text-property
                        pos end 'display
                        (format "⏱ %-3s" (el-signal--time-left item (float-time)))))
                     (setq pos (text-property-any end (point-max) 'el-signal-timed t))))))))))
     el-signal--buffers)
    (unless found (el-signal--stop-countdowns))))

(defun el-signal--countdown-started (event)
  "Record when the message in EVENT will disappear."
  (let ((buf (gethash (alist-get 'chat event) el-signal--buffers))
        (key (el-signal--message-key event)))
    (when (buffer-live-p buf)
      (with-current-buffer buf
        (when-let* ((msg (copy-alist (gethash key el-signal--messages))))
          (dolist (field '(expire_secs expires_at))
            (setf (alist-get field msg) (alist-get field event)))
          (puthash key msg el-signal--messages)
          (el-signal--update-message key))))))

(defun el-signal--chat-timer ()
  "Describe the disappearing message timer of this chat for the mode line."
  (let ((secs (or (alist-get 'timer (gethash el-signal--chat el-signal--chats)) 0)))
    (when (> secs 0) (concat "   ⏱ " (el-signal--duration secs)))))

(defun el-signal--forget-target (key)
  "Cancel a pending reply to or edit of KEY, which no longer exists.
Clear the composer if it still holds the unchanged text of an edit."
  (when (and key (equal key (alist-get 'target el-signal--action)))
    (when (and (equal (alist-get 'kind el-signal--action) "edit")
               (equal (el-signal--draft) (alist-get 'text (gethash key el-signal--messages))))
      (delete-region el-signal--composer (point-max)))
    (setq el-signal--action nil el-signal--action-label nil)
    (force-mode-line-update)))

(defun el-signal--align-outgoing (begin end)
  "Place the message between BEGIN and END in a left-aligned block on the right."
  ;; Measure the widest line once.  The first space reserves the left half
  ;; and the second pushes short blocks closer to the right edge.
  (let* ((width (string-pixel-width (buffer-substring begin (1- end))))
         (prefix (concat (propertize " " 'display '(space :align-to center))
                         (propertize " " 'display
                                     `(space :align-to (- right 1 (,width)))))))
    (add-text-properties begin end
                         (list 'line-prefix prefix 'wrap-prefix '(space :align-to center)))))

(defun el-signal--insert-message (ts previous-day)
  "Insert message TS, adding a date header unless replacing an existing row."
  (let* ((item (gethash ts el-signal--messages))
         (time (seconds-to-time (/ (el-signal--timestamp ts) 1000.0)))
         (date (format-time-string "%A, %d %B" time))
         (mine (alist-get 'mine item)))
    (unless (or (eq previous-day 'replace) (equal date previous-day))
      (insert (propertize date 'face 'el-signal-muted) "\n\n"))
    (let ((begin (point)))
      (insert (propertize (concat (el-signal--label (alist-get 'sender item))
                                 (format-time-string " · %H:%M" time)
                                 (if mine (el-signal--receipt-label item) "")
                                 (el-signal--countdown-label item))
                          'face (if mine 'el-signal-outgoing 'el-signal-incoming))
              "\n")
      (when-let* ((quote (alist-get 'quote item)))
        (insert (propertize
                 (if (alist-get 'unavailable quote) "↪ Original unavailable"
                   (format "↪ %s · %s" (el-signal--label (alist-get 'sender quote))
                           (el-signal--label (alist-get 'text quote))))
                 'face 'el-signal-muted) "\n"))
      (unless (string-empty-p (alist-get 'text item))
        (insert (propertize (alist-get 'text item) 'face 'el-signal-body) "\n"))
      (when-let* ((key (el-signal--attachments ts item)))
        (cl-pushnew key el-signal--preview-queue :test #'equal))
      (when-let* ((poll (alist-get 'poll item)))
        (el-signal--insert-poll poll))
      (el-signal--insert-reactions item)
      (when mine (el-signal--align-outgoing begin (point)))
      (insert "\n")
      (put-text-property begin (point) 'el-signal-ts ts))
    date))

(defun el-signal--update-message (ts)
  "Append or replace TS in place.  Rebuild for deletions and late arrivals."
  (let* ((tail (overlay-start el-signal--gap))
         (last (get-text-property (1- tail) 'el-signal-ts))
         (appendp (or (not last) (el-signal--earlier-p last ts)))
         (start (if appendp tail (el-signal--message-position ts))))
    (if (not (and start (gethash ts el-signal--messages)))
        (el-signal--render)
      (save-excursion
        (with-silent-modifications
          (goto-char start)
          (let ((end (if appendp tail (next-single-property-change start 'el-signal-ts nil tail))))
            (delete-region start end)
            (el-signal--insert-message
             ts (cond ((not appendp) 'replace)
                      (last (format-time-string "%A, %d %B" (seconds-to-time (/ (el-signal--timestamp last) 1000.0))))))
            (add-text-properties start (point)
                                 '(read-only t rear-nonsticky t front-sticky (read-only)))
            (when (= end tail) (move-overlay el-signal--gap (point) (point))))))
      (el-signal--pad-composer (get-buffer-window (current-buffer)))
      (el-signal--next-preview))))

(defun el-signal--render ()
  "Replace the transcript, leaving the composer and its cursor intact."
  (let* ((inhibit-read-only t)
         (inhibit-modification-hooks t)
         (start (marker-position el-signal--composer))
         (offset (when (>= (point) start) (- (point) start)))
         (old (point))
         day)
    (setq el-signal--preview-queue nil)
    (delete-region (point-min) start)
    (goto-char (point-min))
    (el-signal--rule)
    (insert "\n")
    (dolist (ts (sort (hash-table-keys el-signal--messages) #'el-signal--earlier-p))
      (setq day (el-signal--insert-message ts day)))
    (when el-signal--gap (delete-overlay el-signal--gap))
    (setq el-signal--gap (make-overlay (point) (point)))
    (el-signal--rule)
    (insert "\n" (propertize "❯ " 'face 'el-signal-composer))
    (add-text-properties (point-min) (point)
                         '(read-only t rear-nonsticky t front-sticky (read-only)))
    (set-marker el-signal--composer (point))
    (unless el-signal--draft-face
      (setq el-signal--draft-face (make-overlay (point) (point-max) nil nil t))
      (overlay-put el-signal--draft-face 'face 'el-signal-composer))
    (move-overlay el-signal--draft-face (point) (point-max))
    (goto-char (if offset (+ (point) offset) (min old (point))))
    (el-signal--pad-composer (get-buffer-window (current-buffer)))
    (set-buffer-modified-p nil)
    (el-signal--next-preview)))

(defface el-signal-mode-line-unread
  '((((class color) (background dark)) :foreground "#82b0ff" :weight bold)
    (((class color)) :foreground "#215dc9" :weight bold)
    (t :weight bold))
  "Unread Signal message count in the mode line."
  :group 'el-signal)

(defconst el-signal--mode-line-svg
  "<svg xmlns='http://www.w3.org/2000/svg' width='24' height='24' viewBox='0 0 24 24'>
     <path fill='none' stroke='#3875ef' stroke-width='1.6' stroke-dasharray='3 1.5'
           d='M3 17 A10 10 0 1 1 7 21 L1.7 22.3 Z'/>
     <path fill='#3875ef' d='M5.8 16 A7.4 7.4 0 1 1 8 18.2 L5 19 Z'/>
   </svg>"
  "Signal speech bubble for the mode line.")

(defun el-signal--unread-label (total)
  "Return a mode-line label for TOTAL unread messages, or nil."
  (when (and el-signal-mode-line (> total 0))
    (let* ((icon (and (display-images-p) (image-type-available-p 'svg)
                      (create-image el-signal--mode-line-svg 'svg t
                                    :ascent 'center :height (frame-char-height))))
           (label (propertize (format " Signal %d" total)
                              'face 'el-signal-mode-line-unread
                              'help-echo (format "Unread Signal messages: %d" total))))
      (when icon
        (put-text-property 1 7 'display icon label))
      label)))

(defun el-signal--update ()
  (let ((total 0) rows)
    (maphash
     (lambda (key chat)
       (let* ((n (gethash key el-signal--unread 0))
              (last (alist-get 'last chat))
              (ts (alist-get 'ts last)))
         (cl-incf total n)
         (when (or last (> n 0))
           (push (list key (vector (if (> n 0) (number-to-string n) "")
                                   (el-signal--label (alist-get 'name chat))
                                   (el-signal--time ts)
                                   (el-signal--summary last)))
                 rows))))
     el-signal--chats)
    (setq el-signal--indicator (el-signal--unread-label total))
    (when-let* ((buf (el-signal--current-inbox)))
      (with-current-buffer buf
        (setq tabulated-list-entries
              (sort rows (lambda (a b)
                           (cl-flet ((stamp (row)
                                       (or (alist-get 'ts (alist-get 'last
                                                (gethash (car row) el-signal--chats))) 0)))
                             (> (stamp a) (stamp b))))))
        (tabulated-list-print t)
        (if rows
            (el-signal--load-avatars)
          (let ((inhibit-read-only t))
            (insert "No conversations yet.  Press c to choose a contact or group.\n")))))
    (force-mode-line-update t)))

(defun el-signal--record-chat (chat)
  (let ((key (alist-get 'chat chat))
        (count (alist-get 'unread chat)))
    (puthash key chat el-signal--chats)
    (when-let* (((string-prefix-p "group-" key))
                (buf (gethash key el-signal--buffers))
                ((buffer-live-p buf)))
      (with-current-buffer buf
        (let ((name (el-signal--chat-name key)))
          (unless (equal el-signal--title (concat name " · Signal"))
            (setq el-signal--title (concat name " · Signal"))
            (rename-buffer (format "*Signal · %s*" name) t)))))
    (when count
      (if (> count 0)
          (puthash key count el-signal--unread)
        (remhash key el-signal--unread)))))

(defun el-signal--close-hidden-info ()
  (when (and (buffer-live-p el-signal--info-buffer)
             (not (gethash (buffer-local-value 'el-signal--chat el-signal--info-buffer)
                           el-signal--chats)))
    (kill-buffer el-signal--info-buffer)))

(defun el-signal--hide-chat (key)
  "Discard the transcript for KEY when it leaves the visible inbox.
The helper stops sending changes for hidden chats, including expirations."
  (remhash key el-signal--chats)
  (remhash key el-signal--unread)
  (el-signal--close-hidden-info)
  (when-let* ((buf (gethash key el-signal--buffers))
              ((buffer-live-p buf)))
    (with-current-buffer buf
      (el-signal--forget-previews)
      (el-signal--forget-target (alist-get 'target el-signal--action))
      ;; A delayed history response must not restore the old transcript.
      (setq el-signal--messages (make-hash-table :test 'equal)
            el-signal--history-before nil)
      (el-signal--render))))

(defun el-signal--load-inbox (chats)
  (when-let* ((buf (el-signal--current-inbox)))
    (with-current-buffer buf (el-signal--clear-avatars)))
  (clrhash el-signal--chats)
  (clrhash el-signal--unread)
  (mapc #'el-signal--record-chat chats)
  (el-signal--close-hidden-info)
  (maphash (lambda (key _buf)
             (unless (gethash key el-signal--chats) (el-signal--hide-chat key)))
           el-signal--buffers)
  (el-signal--update))

(defun el-signal-refresh ()
  "Refresh the synchronized contact list and latest messages."
  (interactive)
  (el-signal--request "refresh" nil
                      (lambda (result err)
                        (unless err (el-signal--load-inbox result)))))

(defvar-keymap el-signal-inbox-mode-map
  :parent tabulated-list-mode-map
  "<mouse-1>" #'el-signal--click-chat
  "RET" #'el-signal-open-chat
  "c" #'el-signal-new-chat
  "C" #'el-signal-create-group
  "i" #'el-signal-info
  "g" #'el-signal-refresh
  "n" #'next-line
  "p" #'previous-line)

(defun el-signal--print-conversation (key columns)
  "Render the icon and name together in the Conversation column."
  (let ((row (copy-sequence columns))
        (face (if (gethash key el-signal--unread) 'el-signal-unread 'el-signal-body)))
    (aset row 1 (concat (el-signal--avatar-prefix key)
                        (propertize (aref row 1) 'face face 'mouse-face 'highlight)))
    (tabulated-list-print-entry key row)))

(define-derived-mode el-signal-inbox-mode tabulated-list-mode "Signal"
  "Browse recent Signal conversations."
  (el-signal--private)
  (setq-local el-signal--avatars (make-hash-table :test 'equal)
              tabulated-list-printer #'el-signal--print-conversation
              hl-line-face 'el-signal-selected
              hl-line-sticky-flag t)
  (hl-line-mode 1)
  (add-hook 'kill-buffer-hook #'el-signal--clear-avatars nil t)
  (add-hook 'window-scroll-functions #'el-signal--schedule-avatars nil t)
  (add-hook 'window-size-change-functions #'el-signal--schedule-avatars nil t)
  (setq tabulated-list-format [("New" 5 nil) ("Conversation" 26 nil)
                               ("Time" 13 nil) ("Last message" 0 nil)]
        tabulated-list-padding 1)
  (setq-local mode-line-process '("  " el-signal--status "   c New chat   C New group   RET Open   i Info"))
  (tabulated-list-init-header))

(defun el-signal--chat-window (overview)
  "Return the chat window paired with OVERVIEW while both still show Signal."
  (when-let* (((window-live-p overview))
              ((eq (window-buffer overview) (el-signal--current-inbox)))
              (chat (window-parameter overview 'el-signal-chat-window))
              ((window-live-p chat))
              ((eq overview (window-parameter chat 'el-signal-overview)))
              ((or (buffer-local-value 'el-signal--chat (window-buffer chat))
                   (buffer-local-value 'el-signal--image-owner (window-buffer chat)))))
    chat))

(defun el-signal--split-overview (overview)
  "Keep roughly two fifths of OVERVIEW above the chat when there is room."
  (let* ((height (window-total-height overview))
         (top (max 6 (window-min-size overview) (round (* height 0.4)))))
    (when (and (not (window-dedicated-p overview))
               (>= (- height top) (max 9 window-min-height)))
      (when-let* ((chat (ignore-errors (split-window overview top 'below))))
        (set-window-parameter overview 'el-signal-chat-window chat)
        (set-window-parameter chat 'el-signal-overview overview)
        chat))))

(defun el-signal-inbox ()
  "Focus the overview above the current chat, or show the inbox here."
  (interactive)
  (let* ((chat (selected-window))
         (overview (window-parameter chat 'el-signal-overview)))
    (if (eq chat (el-signal--chat-window overview))
        (select-window overview)
      (setq el-signal--inbox-buffer (or (el-signal--current-inbox)
                                       (generate-new-buffer el-signal--inbox)))
      (switch-to-buffer el-signal--inbox-buffer)))
  (unless (derived-mode-p 'el-signal-inbox-mode) (el-signal-inbox-mode))
  (el-signal--update))

(defun el-signal--history (&optional before)
  (let ((buf (current-buffer))
        (transcript el-signal--messages))
    (el-signal--request
     "history" `((chat . ,el-signal--chat) (before . ,(or before :null)))
     (lambda (items err)
       (when (and (not err) (buffer-live-p buf)
                  (eq transcript (buffer-local-value 'el-signal--messages buf)))
         (with-current-buffer buf
           (dolist (item items)
             (puthash (el-signal--message-key item) item el-signal--messages))
           ;; History pages arrive newest first.  Reopening a chat refreshes
           ;; its latest page without moving an older cursor forward.
           (when-let* ((oldest (alist-get 'ts (car (last items)))))
             (setq el-signal--history-before
                   (min oldest (or el-signal--history-before oldest))))
           (el-signal--render)
           (if before
               (when-let* ((oldest (el-signal--message-key (car (last items))))
                           (pos (el-signal--message-position oldest)))
                 (goto-char pos))
             (el-signal--mark-read))))))))

(defun el-signal-load-older ()
  "Load up to fifty earlier messages."
  (interactive)
  (el-signal--history el-signal--history-before))

(defun el-signal--typing-stop ()
  "End an outgoing typing interval, including on send and chat close."
  (when el-signal--typing-stop-timer
    (cancel-timer el-signal--typing-stop-timer)
    (setq el-signal--typing-stop-timer nil el-signal--last-typed 0)
    (when (equal el-signal--status "Connected")
      (el-signal--request "activity" `((chat . ,el-signal--chat) (stopped . t))))))

(defun el-signal--typing-start ()
  (when (and el-signal-send-typing (equal el-signal--status "Connected")
             (>= (point) el-signal--composer))
    (when (> (- (float-time) el-signal--last-typed) 8)
      (el-signal--request "activity" `((chat . ,el-signal--chat)))
      (setq el-signal--last-typed (float-time)))
    (when el-signal--typing-stop-timer (cancel-timer el-signal--typing-stop-timer))
    (setq el-signal--typing-stop-timer
          (run-at-time 3 nil
                       (lambda (buf)
                         (when (buffer-live-p buf)
                           (with-current-buffer buf (el-signal--typing-stop))))
                       (current-buffer)))))

(defun el-signal--refresh-read-cutoff ()
  "Fetch a missing unread sequence before acknowledging any arrivals."
  (unless el-signal--refreshing-cutoff
    (let ((buf (current-buffer)))
      (setq el-signal--refreshing-cutoff t)
      (el-signal--request
       "refresh" nil
       (lambda (chats err)
         (when (buffer-live-p buf)
           (with-current-buffer buf
             (setq el-signal--refreshing-cutoff nil)
             (unless err
               (el-signal--load-inbox chats)
               (when (alist-get 'through (gethash el-signal--chat el-signal--chats))
                 (el-signal--mark-read))))))))))

(defun el-signal--mark-read ()
  (when (and el-signal--chat (eq (window-buffer (selected-window)) (current-buffer))
             (gethash el-signal--chat el-signal--unread))
    (let* ((chat (gethash el-signal--chat el-signal--chats))
           (latest (el-signal--message-key (alist-get 'last chat)))
           (through (alist-get 'through chat)))
      (cond
       ((null through) (el-signal--refresh-read-cutoff))
       ((or (not latest) (gethash latest el-signal--messages))
        (el-signal--request
         "mark_read" `((chat . ,el-signal--chat) (through . ,through)
                       ,@(when el-signal-send-read-receipts
                           '((receipts . t))))
         (lambda (_result err)
           (when (and err (process-live-p el-signal--process)) (el-signal-refresh))))
        (remhash el-signal--chat el-signal--unread)
        (el-signal--update))))))

(defun el-signal--draft ()
  (buffer-substring-no-properties el-signal--composer (point-max)))

(defun el-signal-send ()
  "Send the current draft when synchronized, retaining it until success."
  (interactive)
  (unless (equal el-signal--status "Connected") (user-error "Signal is not connected"))
  (when el-signal--sending (user-error "A send is already pending"))
  (let ((text (el-signal--draft)))
    (when (and (string-blank-p text) (not (equal (alist-get 'kind el-signal--action) "attach")))
      (user-error "Empty message"))
    (when (and (equal (alist-get 'kind el-signal--action) "attach")
               (not (yes-or-no-p (format "Send file %s? " (alist-get 'path el-signal--action)))))
      (user-error "Cancelled"))
    (el-signal--typing-stop)
    (el-signal--submit text el-signal--action t)))

(defun el-signal--submit (text action from-draft)
  "Track a send and only consume the composer when FROM-DRAFT is non-nil."
  (when el-signal--sending (user-error "A send is already pending"))
  (let ((buf (current-buffer)))
    (el-signal--request
     "send" `((chat . ,el-signal--chat) (text . ,text)
              (action . ,(or action :null)))
     (lambda (_result err)
       (when (buffer-live-p buf)
         (with-current-buffer buf
           (setq el-signal--sending nil
                 el-signal--delivery (cond ((not err) "Sent")
                                           (from-draft "Failed · draft retained")
                                           (t "Failed")))
           (when (and from-draft (not err)) (setq el-signal--action nil el-signal--action-label nil))
           (when (and from-draft (not err) (equal text (el-signal--draft)))
             (delete-region el-signal--composer (point-max))
             (set-buffer-modified-p nil))
           (force-mode-line-update)))))
    (setq el-signal--sending t el-signal--delivery "Sending…")
    (force-mode-line-update)))

(defun el-signal--target (&optional mine)
  "Return timestamp at point, optionally requiring a message of MINE."
  (let* ((ts (get-text-property (point) 'el-signal-ts))
         (msg (gethash ts el-signal--messages)))
    (unless msg (user-error "Move point to a message first"))
    (when (and mine (not (alist-get 'mine msg)))
      (user-error "Choose one of your own messages"))
    ts))

(defun el-signal--set-action (action label)
  (when el-signal--sending (user-error "Send pending"))
  (setq el-signal--action action el-signal--action-label label)
  (goto-char (point-max))
  (force-mode-line-update))

(defun el-signal-cancel-action ()
  "Cancel a pending attachment, reply or edit, keeping the draft."
  (interactive)
  (el-signal--set-action nil nil))

(defun el-signal-attach (file)
  "Attach a local FILE to the next message."
  (interactive "fAttach local file: ")
  (when (file-remote-p file) (user-error "Choose a local file"))
  (unless (file-regular-p file) (user-error "Choose a regular file"))
  (el-signal--set-action `((kind . "attach") (path . ,(expand-file-name file)))
                         (concat "Attach " (file-name-nondirectory file))))

(defun el-signal-download ()
  "Save an attachment from the message at point to a new file."
  (interactive)
  (let* ((ts (el-signal--target))
         (count (or (alist-get 'files (gethash ts el-signal--messages)) 0)))
    (when (zerop count) (user-error "No attachments on this message"))
    (let ((number (if (= count 1) 1 (read-number (format "Attachment (1-%d): " count)))))
      (unless (and (integerp number) (<= 1 number count)) (user-error "Invalid attachment number"))
      (el-signal--save-attachment ts (1- number)))))

(defun el-signal--save-attachment (ts index)
  (let ((file (expand-file-name (read-file-name "Save attachment to new local file: "))))
    (when (or (file-remote-p file) (file-exists-p file)) (user-error "Choose a new local file"))
    (el-signal--request "download" `((chat . ,el-signal--chat) (ts . ,ts)
                                     (index . ,index) (path . ,file))
                        (lambda (_ err) (unless err (message "Signal attachment saved"))))))

(defun el-signal-reply ()
  "Quote the message at point in the next send."
  (interactive)
  (let ((ts (el-signal--target)))
    (el-signal--set-action `((kind . "reply") (target . ,ts))
                           (concat "Reply to " (el-signal--time ts t)))))

(defun el-signal-edit ()
  "Load your message at point into the empty composer for editing."
  (interactive)
  (unless (string-empty-p (el-signal--draft)) (user-error "Finish your draft first"))
  (let ((ts (el-signal--target t)))
    (when (alist-get 'poll (gethash ts el-signal--messages))
      (user-error "Polls cannot be edited"))
    (el-signal--set-action `((kind . "edit") (target . ,ts))
                           (concat "Edit " (el-signal--time ts t)))
    (insert (alist-get 'text (gethash ts el-signal--messages)))))

(defun el-signal--immediate (action)
  (unless (equal el-signal--status "Connected") (user-error "Connect to Signal first"))
  (el-signal--submit "" action nil))

(defvar el-signal--recent-emoji nil "Emoji picked in this session, newest first.")
(defvar el-signal--emoji-table nil "Cached (LABEL . EMOJI) rows sorted by name.")

(defun el-signal--emoji-name (emoji)
  (or (and (hash-table-p (bound-and-true-p emoji--names))
           (gethash emoji emoji--names))
      ""))

(defun el-signal--emoji-row (emoji)
  (cons (string-trim-right (format "%s  %s" emoji (el-signal--emoji-name emoji))) emoji))

(defun el-signal--emoji-table ()
  "Return every emoji Emacs knows by name, loading its table once."
  (or el-signal--emoji-table
      (setq el-signal--emoji-table
            (let (rows)
              (when (and (require 'emoji nil t) (fboundp 'emoji--init))
                (ignore-errors (emoji--init))
                (when (hash-table-p (bound-and-true-p emoji--names))
                  (maphash (lambda (emoji name) (push (cons name emoji) rows)) emoji--names)))
              (mapcar (lambda (row) (el-signal--emoji-row (cdr row)))
                      (sort rows (lambda (a b) (string< (car a) (car b)))))))))

(defun el-signal--valid-emoji-p (text)
  "Accept typed or pasted TEXT that looks like a short emoji sequence."
  (and (not (string-empty-p text)) (<= (length text) 16)
       (not (string-match-p "[[:ascii:][:space:]\u2028\u2029\u202a-\u202e\u2066-\u2069]" text))))

(add-to-list 'completion-category-defaults '(el-signal-emoji (styles substring basic)))

(defun el-signal--match-emoji (input choices)
  "Resolve typed INPUT against CHOICES.
Prefer an exact emoji name, else the first row containing INPUT."
  (let ((needle (downcase input)))
    (cdr (or (cl-find-if (lambda (row) (equal (el-signal--emoji-name (cdr row)) needle)) choices)
             (cl-find-if (lambda (row) (string-search needle (downcase (car row)))) choices)))))

(defun el-signal--read-emoji (prompt &optional extras)
  "Read an emoji with PROMPT, searching anywhere in its name.
Recent and quick emoji come first; RET on empty input picks the first.
EXTRAS are offered before them and returned unchanged.  Typed or pasted
emoji are accepted as well."
  (let* ((all (el-signal--emoji-table))  ; Load names before labelling favourites.
         (favourites (delete-dups (append el-signal--recent-emoji
                                          (copy-sequence el-signal-quick-emoji))))
         (default (car favourites))
         (choices (append (mapcar (lambda (s) (cons s s)) extras)
                          (mapcar #'el-signal--emoji-row favourites)
                          (cl-remove-if (lambda (row) (member (cdr row) favourites)) all)))
         (table (lambda (string pred action)
                  (if (eq action 'metadata)
                      '(metadata (category . el-signal-emoji)
                                 (display-sort-function . identity)
                                 (cycle-sort-function . identity))
                    (complete-with-action action choices string pred))))
         (input (string-trim
                 (completing-read (format-prompt (string-remove-suffix ": " prompt) default)
                                  table nil nil)))
         (emoji (or (cdr (assoc input choices))
                    (and (string-empty-p input) default)
                    (and (el-signal--valid-emoji-p input) input)
                    (and (not (string-empty-p input)) (el-signal--match-emoji input choices))
                    (user-error "Choose an emoji"))))
    (unless (member emoji extras)
      (setq el-signal--recent-emoji
            (take 12 (cons emoji (delete emoji el-signal--recent-emoji)))))
    emoji))

(defun el-signal-insert-emoji (emoji)
  "Insert EMOJI, chosen by name, into the draft."
  (interactive (list (el-signal--read-emoji "Insert emoji: ")))
  (when (< (point) el-signal--composer) (goto-char (point-max)))
  (insert emoji))

(defun el-signal--insert-poll (poll)
  (insert (propertize
           (concat (if (alist-get 'closed poll) "Poll closed" "Poll · C-c v to vote")
                   (if (alist-get 'multiple poll) " · multiple choices" " · single choice"))
           'face 'el-signal-muted) "\n")
  (cl-loop for option in (alist-get 'options poll)
           for count in (alist-get 'counts poll)
           for i from 0
           do (insert (format "  [%s] %s · %d\n"
                              (if (memq i (alist-get 'mine poll)) "x" " ")
                              (el-signal--label option) count))))

(defun el-signal-create-poll ()
  "Create a group poll without changing the current draft."
  (interactive)
  (unless (string-prefix-p "group-" (or el-signal--chat ""))
    (user-error "Choose a group chat"))
  (let ((question (string-trim (read-string "Poll question: " nil t)))
        options)
    (when (string-empty-p question) (user-error "Enter a question"))
    (cl-loop for i from 1 to 10
             for option = (string-trim
                           (read-string (format "Option %d%s: " i (if (> i 2) " (RET to finish)" ""))
                                        nil t))
             until (string-empty-p option)
             do (push option options))
    (when (< (length options) 2) (user-error "Enter at least two options"))
    (let ((multiple (y-or-n-p "Allow multiple choices? ")))
      (when (yes-or-no-p (format "Send poll with %d options? " (length options)))
        (el-signal--immediate
         `((kind . "poll") (question . ,question) (options . ,(vconcat (nreverse options)))
           (multiple . ,(if multiple t :false))))))))

(defun el-signal--open-poll (target)
  (let ((poll (alist-get 'poll (gethash target el-signal--messages))))
    (unless poll (user-error "Choose a poll"))
    (when (alist-get 'closed poll) (user-error "Poll already closed"))
    poll))

(defun el-signal-vote ()
  "Vote on the poll at point, replace your vote, or withdraw it."
  (interactive)
  (let* ((target (el-signal--target))
         (poll (el-signal--open-poll target))
         (multiple (alist-get 'multiple poll))
         (choices (copy-sequence (alist-get 'mine poll)))
         (options (cl-loop for option in (alist-get 'options poll) for i from 1
                           collect (format "%d. %s" i (el-signal--label option))))
         done)
    (while (not done)
      (let* ((labels (cl-loop for option in options for i from 0
                              collect (if (and multiple (memq i choices))
                                          (concat "[x] " option) option)))
             (answer (completing-read
                      (if multiple "Toggle choice or submit: " "Vote: ")
                      (append labels (when multiple '("Submit"))
                              (when (alist-get 'mine poll) '("Withdraw vote"))) nil t nil t))
             (index (cl-position answer labels :test #'equal)))
        (cond ((equal answer "Withdraw vote") (setq choices nil done t))
              ((equal answer "Submit") (setq done t))
              ((null index) (user-error "Choose an option"))
              ((not multiple) (setq choices (list index) done t))
              ((memq index choices) (setq choices (delq index choices)))
              (t (push index choices)))))
    (el-signal--immediate `((kind . "vote") (target . ,target)
                            (choices . ,(vconcat (sort choices #'<)))))))

(defun el-signal-end-poll ()
  "Close your poll at point."
  (interactive)
  (let ((target (el-signal--target t)))
    (el-signal--open-poll target)
    (when (yes-or-no-p "End this poll for everyone? ")
      (el-signal--immediate `((kind . "end_poll") (target . ,target))))))

(defun el-signal-react ()
  "Send, replace or remove a reaction to the message at point."
  (interactive)
  (let* ((target (el-signal--target))
         (own (alist-get 'my_reaction (gethash target el-signal--messages)))
         (choice (el-signal--read-emoji "React: " (and own '("Remove my reaction"))))
         (remove (equal choice "Remove my reaction")))
    (el-signal--immediate `((kind . "react") (target . ,target)
                            (emoji . ,(if remove own choice)) (remove . ,(if remove t :false))))))

(defun el-signal-delete ()
  "Request deletion of your message at point for everyone."
  (interactive)
  (let ((target (el-signal--target t)))
    (when (yes-or-no-p "Request deletion for everyone? ")
      (el-signal--immediate `((kind . "delete") (target . ,target))))))

(defun el-signal--jump-to-result (buf matches)
  "Revalidate the selection because deletes can arrive during completion."
  (when (buffer-live-p buf)
    ;; Completion returns a label, so keep labels unique even if two
    ;; members have the same name, message text and service ID suffix.
    (let* ((choices
            (cl-loop for msg in matches for rank from 1
                     collect (cons (format "%s  %s  %s  [%d]"
                                           (el-signal--time (alist-get 'ts msg) t)
                                           (el-signal--label (alist-get 'sender msg))
                                           (el-signal--summary msg) rank)
                                   (el-signal--message-key msg))))
           (target (cdr (assoc (completing-read "Jump to: " choices nil t nil t) choices))))
      (when (and target (buffer-live-p buf))
        (with-current-buffer buf
          (el-signal--request
           "message" `((chat . ,el-signal--chat) (target . ,target))
           (lambda (item err)
             (when (and (not err) (buffer-live-p buf)
                        (equal target (el-signal--message-key item)))
               (switch-to-buffer buf)
               (puthash target item el-signal--messages)
               (el-signal--render)
               (goto-char (el-signal--message-position target))))))))))

(defun el-signal-search (query)
  "Find the latest 100 matching local messages in this chat for QUERY."
  (interactive (list (read-string "Search chat: " nil t)))
  (when (string-blank-p query) (user-error "Enter search text"))
  (let ((buf (current-buffer)))
    (el-signal--request
     "search" `((chat . ,el-signal--chat) (query . ,query))
     (lambda (matches err)
       (unless err
         (if matches
             (run-at-time 0 nil (lambda () (el-signal--jump-to-result buf matches)))
           (message "No matching messages")))))))

(defun el-signal--activity (event)
  (let ((buf (gethash (alist-get 'chat event) el-signal--buffers)))
    (when (buffer-live-p buf)
      (with-current-buffer buf
        (if (equal (alist-get 'event event) "typing")
            (progn
              (when (timerp el-signal--typing-timer) (cancel-timer el-signal--typing-timer))
              (setq el-signal--typing (when (alist-get 'active event) "Typing…"))
              (when el-signal--typing
                (setq el-signal--typing-timer
                      (run-at-time 12 nil
                                   (lambda ()
                                     (when (buffer-live-p buf)
                                       (with-current-buffer buf
                                         (setq el-signal--typing nil)
                                         (force-mode-line-update)))))))
              (force-mode-line-update))
          (dolist (ts (alist-get 'timestamps event))
            (when-let* ((msg (gethash ts el-signal--messages))
                        ((alist-get 'mine msg)))
              (unless (alist-get 'read msg)
                (puthash ts (cons '(read . t) msg) el-signal--messages)
                (el-signal--update-message ts)))))))))

(defvar-keymap el-signal-chat-mode-map
  "C-c C-a" #'el-signal-attach
  "C-c C-d" #'el-signal-download
  "C-c C-r" #'el-signal-reply
  "C-c C-e" #'el-signal-edit
  "C-c C-k" #'el-signal-cancel-action
  "C-c C-s" #'el-signal-search
  "C-c C-c" #'el-signal-send
  "C-c C-b" #'el-signal-inbox
  "C-c C-p" #'el-signal-load-older
  "C-c :" #'el-signal-insert-emoji
  "C-c i" #'el-signal-info
  "C-c p" #'el-signal-create-poll
  "C-c v" #'el-signal-vote
  "C-c x" #'el-signal-end-poll
  "C-c ;" #'el-signal-react)

(define-derived-mode el-signal-chat-mode fundamental-mode "Signal Chat"
  "Compose below the prompt.  RET inserts a newline and C-c C-c sends."
  (el-signal--private)
  (el-signal--style)
  (setq-local header-line-format '("  " (:propertize el-signal--title face el-signal-title))
              mode-line-format '("  " el-signal--status el-signal--indicator
                                 (:eval (when (equal el-signal--status "Connected") "    E2EE"))
                                 (:eval (el-signal--chat-timer))
                                 "   " el-signal--delivery " " el-signal--action-label
                                 " " el-signal--typing)
              el-signal--messages (make-hash-table :test 'equal)
              el-signal--composer (copy-marker (point-min)))
  (visual-line-mode 1)
  (add-hook 'window-size-change-functions #'el-signal--pad-composer nil t)
  (add-hook 'after-change-functions #'el-signal--draft-changed nil t)
  (add-hook 'post-command-hook #'el-signal--mark-read nil t)
  (add-hook 'kill-buffer-hook #'el-signal--forget-previews nil t)
  (add-hook 'kill-buffer-hook #'el-signal--typing-stop nil t)
  (add-hook 'post-self-insert-hook #'el-signal--typing-start nil t)
  (el-signal--render))

(defun el-signal-open-chat (&optional key)
  "Open the conversation at point or the one identified by KEY."
  (interactive)
  (let* ((key (or key (tabulated-list-get-id) (user-error "Press c to choose a conversation")))
         (chat (gethash key el-signal--chats))
         (buf (gethash key el-signal--buffers)))
    (unless chat (user-error "Conversation unavailable"))
    (unless (buffer-live-p buf)
      (setq buf (generate-new-buffer (format "*Signal · %s*" (el-signal--label (alist-get 'name chat)))))
      (puthash key buf el-signal--buffers)
      (with-current-buffer buf
        (el-signal-chat-mode)
        (setq el-signal--chat key)))
    (when (derived-mode-p 'el-signal-inbox-mode)
      (let ((top (selected-window)))
        (when-let* ((bottom (or (el-signal--chat-window top)
                                (el-signal--split-overview top))))
          (select-window bottom))))
    (switch-to-buffer buf)
    (setq el-signal--title (concat (el-signal--chat-name key) " · Signal"))
    (el-signal--render)
    (el-signal--mark-read)
    (el-signal--history)))

(defun el-signal--read-chat (prompt)
  (let (choices)
    (maphash (lambda (key chat)
               (push (cons (format "%s  [%s]" (el-signal--label (alist-get 'name chat))
                                   (string-limit key 10 t)) key) choices))
             el-signal--chats)
    (unless choices (user-error "Waiting for synchronized contacts"))
    (cdr (assoc (completing-read prompt choices nil t nil t) choices))))

(defun el-signal-new-chat ()
  "Choose a contact or existing group with completion."
  (interactive)
  (el-signal-open-chat (el-signal--read-chat "Signal chat: ")))

(defvar-keymap el-signal-info-mode-map
  :parent special-mode-map
  "a" #'el-signal-open-avatar
  "e" #'el-signal-edit-group
  "g" #'el-signal-info
  "q" (lambda () (interactive) (quit-window t)))

(define-derived-mode el-signal-info-mode special-mode "Signal Info"
  "View conversation details.
Press a for the avatar, g to refresh and q to return."
  (el-signal--private)
  (el-signal--style)
  (add-hook 'kill-buffer-hook #'el-signal--close-original nil t)
  (visual-line-mode 1))

(defun el-signal--info-field (label value)
  (when value
    (let ((text (string-trim (el-signal--label (format "%s" value)))))
      (unless (string-empty-p text)
        (insert (propertize (concat label "  ") 'face 'el-signal-muted) text "\n")))))

(defun el-signal--info-person (person)
  (let ((name (alist-get 'name person)) (id (alist-get 'id person)))
    (if (equal name id) id (format "%s  [%s]" name id))))

(defvar-local el-signal--group-info nil)

(defun el-signal-open-avatar ()
  "Open the contact or group avatar at its original size from Signal Info."
  (interactive)
  (unless (derived-mode-p 'el-signal-info-mode) (user-error "Open Signal Info first"))
  (unless (display-images-p) (user-error "This display cannot show images"))
  (when (and el-signal--group-info (not (alist-get 'has_image el-signal--group-info)))
    (user-error "This group has no image"))
  (let ((buf (current-buffer))
        (win (selected-window))
        (tick (buffer-chars-modified-tick)))
    (message "Signal: loading avatar…")
    (el-signal--request
     "open_avatar" `((chat . ,el-signal--chat))
     (lambda (data err)
       ;; The same Info buffer can be refreshed or reused for another chat.
       (when (and (not err) (window-live-p win) (eq (window-buffer win) buf)
                  (= tick (buffer-chars-modified-tick buf)))
         (with-current-buffer buf
           (if (not data)
               (message "Signal: avatar unavailable")
             (condition-case nil
                 (el-signal--show-original win nil data)
               (error (message "Signal: cannot display avatar"))))))))))

(defun el-signal--group-title (&optional current)
  (let ((title (string-trim (read-string "Group name: " current t))))
    (when (or (string-empty-p title) (> (length title) 32)
              (string-match-p "[[:cntrl:]]" title))
      (user-error "Enter a single-line name of 1–32 characters"))
    title))

(defun el-signal--group-description (&optional current)
  (let ((text (read-string "Description (optional): " current t)))
    (when (> (length text) 480) (user-error "Description exceeds 480 characters"))
    text))

(defun el-signal--group-image ()
  (let ((file-name-history nil)
        (use-dialog-box nil))
    (let ((path (expand-file-name (read-file-name "Group image: " nil nil t))))
      (when (or (file-remote-p path) (not (file-regular-p path)) (not (file-readable-p path)))
        (user-error "Choose a readable local image"))
      path)))

(defun el-signal--group-contacts (&optional info)
  (let ((excluded (mapcar (lambda (m) (alist-get 'id (alist-get 'person m)))
                          (append (alist-get 'members info) (alist-get 'invited info)
                                  (alist-get 'requests info))))
        choices)
    (maphash (lambda (id chat)
               (unless (or (string-prefix-p "group-" id) (alist-get 'self chat)
                           (member id excluded))
                 (push (cons (format "%s  [%s]" (el-signal--chat-name id) id) id) choices)))
             el-signal--chats)
    choices))

(defun el-signal--group-result (result)
  (message "Signal: group saved%s%s"
           (if (> (alist-get 'pending result 0) 0)
               (format " · %d pending invitation(s)" (alist-get 'pending result)) "")
           (if (alist-get 'notified result) ""
             " · Some notifications may have failed. Check your phone")))

(defun el-signal-create-group ()
  "Create a Signal group with selected contacts and an optional image."
  (interactive)
  (unless (equal el-signal--status "Connected") (user-error "Connect to Signal first"))
  (let ((title (el-signal--group-title))
        (choices (el-signal--group-contacts))
        (origin (current-buffer))
        (process el-signal--process)
        selected)
    (while choices
      (let* ((label (completing-read "Add member: " (cons '("Done") choices) nil t nil t "Done"))
             (pair (assoc label choices)))
        (if pair
            (progn (push pair selected) (setq choices (delq pair choices)))
          (setq choices nil))))
    (let ((description (el-signal--group-description))
          (avatar (when (y-or-n-p "Set a group image? ") (el-signal--group-image))))
      (when (and (yes-or-no-p
                  (format "Create “%s” with %s? " (el-signal--label title)
                          (if selected (mapconcat #'car selected ", ") "only yourself")))
                 (eq process el-signal--process))
        (el-signal--request
         "create_group" `((title . ,title) (description . ,description)
                          (members . ,(vconcat (mapcar #'cdr selected)))
                          ,@(when avatar `((avatar . ,avatar))))
         (lambda (result err)
           (unless err
             (let ((key (alist-get 'chat result)))
               (when (and (eq origin (window-buffer (selected-window)))
                          (gethash key el-signal--chats))
                 (with-current-buffer origin (el-signal-open-chat key))))
             (el-signal--group-result result))))
        (message "Creating Signal group…")))))

(defun el-signal--group-actions (info)
  (let* ((me (alist-get 'me info))
         (members (alist-get 'members info))
         (mine (cl-find me members :test #'equal
                        :key (lambda (m) (alist-get 'id (alist-get 'person m)))))
         (admin (equal (alist-get 'role mine) "Administrator"))
         (permissions (alist-get 'permissions info)))
    (append
     (when (or admin (member (alist-get 'attributes permissions) '("Member" "Any")))
       '(("Rename group" . "title") ("Edit description" . "description")
         ("Set image" . "avatar") ("Remove image" . "clear_avatar")))
     (when (or admin (member (alist-get 'members permissions) '("Member" "Any")))
       '(("Add member" . "add")))
     (when admin
       '(("Remove member" . "remove") ("Make admin" . "promote")
         ("Remove admin role" . "demote") ("Revoke invitation" . "revoke"))))))

(defun el-signal--group-targets (info kind)
  (if (equal kind "add") (el-signal--group-contacts info)
    (cl-loop for m in (alist-get (if (equal kind "revoke") 'invited 'members) info)
             for person = (alist-get 'person m)
             for id = (alist-get 'id person)
             for admin = (equal (alist-get 'role m) "Administrator")
             unless (or (equal id (alist-get 'me info))
                        (and admin (equal kind "promote"))
                        (and (not admin) (equal kind "demote")))
             collect (cons (el-signal--label (el-signal--info-person person)) id))))

(defun el-signal-edit-group ()
  "Choose a change to the group shown in Signal Info."
  (interactive)
  (unless (equal el-signal--status "Connected") (user-error "Connect to Signal first"))
  (unless el-signal--group-info (user-error "Open group info with i or C-c i first"))
  (let* ((info el-signal--group-info)
         (key el-signal--chat)
         (buf (current-buffer))
         (choices (or (el-signal--group-actions info) (user-error "Only admins can edit this group")))
         (label (completing-read "Group change: " choices nil t nil t))
         (kind (or (cdr (assoc label choices)) (user-error "Choose a change")))
         (target nil)
         (fields
          (pcase kind
            ("title" `((title . ,(el-signal--group-title (alist-get 'name info)))))
            ("description" `((description . ,(el-signal--group-description (alist-get 'description info)))))
            ("avatar" `((path . ,(el-signal--group-image))))
            ("clear_avatar" nil)
            (_ (let ((people (or (el-signal--group-targets info kind)
                                 (user-error "No eligible contacts"))))
                 (setq target (completing-read "Choose person: " people nil t nil t))
                 `((member . ,(or (cdr (assoc target people)) (user-error "Choose a person")))))))))
    (when (and (yes-or-no-p (format "%s%s · %s? " label (if target (concat " " target) "")
                                    (el-signal--label (alist-get 'name info))))
               (eq info el-signal--group-info))
      (el-signal--request
       "update_group" `((chat . ,key) (revision . ,(alist-get 'revision info))
                        (change . ((kind . ,kind) ,@fields)))
       (lambda (result err)
         (when (and (buffer-live-p buf) (equal key (buffer-local-value 'el-signal--chat buf))
                    (gethash key el-signal--chats) (process-live-p el-signal--process))
           (with-current-buffer buf (el-signal-info key)))
         (unless err (el-signal--group-result result))))
      (message "Updating Signal group…"))))

(defun el-signal--info-members (title members)
  (insert (propertize (format "\n%s (%d)\n" title (length members)) 'face 'el-signal-title))
  (dolist (member members)
    (let ((role (alist-get 'role member)))
      (el-signal--info-field
       (pcase role ("Default" "Member") ('nil "Request") (_ role))
       (el-signal--info-person (alist-get 'person member))))
    (el-signal--info-field "  Label" (string-join (delq nil (list (alist-get 'emoji member)
                                                                 (alist-get 'label member))) " "))
    (el-signal--info-field "  Joined at revision" (alist-get 'joined member))
    (when-let* ((by (alist-get 'invited_by member)))
      (el-signal--info-field "  Invited by" (el-signal--info-person by)))
    (when-let* ((ts (alist-get 'ts member)) ((> ts 0)))
      (el-signal--info-field "  Date" (el-signal--time ts t)))))

(defun el-signal--info-group (info)
  (el-signal--info-field "Group image" (if (alist-get 'has_image info) "Set" "None"))
  (el-signal--info-field "Description" (alist-get 'description info))
  (el-signal--info-field "Revision" (alist-get 'revision info))
  (when-let* ((permissions (alist-get 'permissions info)))
    (insert (propertize "\nPermissions\n" 'face 'el-signal-title))
    (dolist (field '((attributes . "Edit group details") (members . "Add members")
                     (member_label . "Edit member labels") (add_from_invite_link . "Join by link")))
      (let ((access (alist-get (car field) permissions)))
        (el-signal--info-field
         (cdr field)
         (pcase access
           ("Any" "Anyone") ("Member" "Members")
           ("Administrator" (if (eq (car field) 'add_from_invite_link)
                                "Admin approval required" "Admins"))
           ("Unsatisfiable" "Disabled") (_ "Unknown"))))))
  (el-signal--info-members "Members" (alist-get 'members info))
  (el-signal--info-members "Pending invitations" (alist-get 'invited info))
  (el-signal--info-members "Join requests" (alist-get 'requests info)))

(defun el-signal--info-contact (info)
  (el-signal--info-field "Phone" (or (alist-get 'phone info) "Unavailable"))
  (el-signal--info-field "Profile name" (alist-get 'profile_name info))
  (el-signal--info-field "About" (string-join (delq nil (list (alist-get 'about_emoji info)
                                                             (alist-get 'about info))) " "))
  (el-signal--info-field "Profile fetched" (el-signal--time (alist-get 'profile_fetched info) t))
  (el-signal--info-field "Verification" (or (alist-get 'verification info) "Unknown"))
  (when (assq 'unrestricted_sealed_sender info)
    (el-signal--info-field "Sealed sender from anyone"
                           (if (alist-get 'unrestricted_sealed_sender info) "Yes" "No")))
  (el-signal--info-field "Timer version" (alist-get 'timer_version info))
  (el-signal--info-field "Inbox position" (alist-get 'inbox_position info))
  (when (assq 'shared_groups info)
    (let ((groups (alist-get 'shared_groups info)))
      (insert (propertize (format "\nShared groups (%d)\n" (length groups)) 'face 'el-signal-title))
      (dolist (name groups) (insert "  " (el-signal--label name) "\n")))))

(defun el-signal--insert-info (key info)
  (let* ((group (equal (alist-get 'kind info) "group"))
         (timer (alist-get 'timer info))
         (last (alist-get 'last (gethash key el-signal--chats))))
    (when (and (display-images-p) (or (not group) (alist-get 'has_image info)))
      (let* ((inbox (el-signal--current-inbox))
             (avatar (and inbox (gethash key (buffer-local-value 'el-signal--avatars inbox)))))
        (insert-text-button "View avatar" 'display (and (consp avatar) avatar)
                            'action (lambda (_) (el-signal-open-avatar))
                            'help-echo "Open avatar at original size (a)")
        (insert "  ")))
    (insert (propertize (el-signal--label (alist-get 'name info)) 'face 'el-signal-title)
            (if group "  ·  Group\n\n" "  ·  Contact\n\n"))
    (el-signal--info-field (cond (group "Local group ID")
                                 ((string-prefix-p "PNI:" key) "Phone number ID")
                                 (t "Account ID")) key)
    (el-signal--info-field "Unread" (gethash key el-signal--unread 0))
    (el-signal--info-field "Last message" (el-signal--time (alist-get 'ts last) t))
    (el-signal--info-field "Disappearing messages"
                           (cond ((null timer) "Unknown")
                                 ((zerop timer) "Off")
                                 (t (format-seconds "%dd %hh %mm %ss%z" timer))))
    (if group
        (progn
          (setq el-signal--group-info info)
          (when (el-signal--group-actions info)
            (insert (propertize "Press e to edit this group.\n" 'face 'el-signal-muted)))
          (el-signal--info-group info))
      (el-signal--info-contact info))))

(defun el-signal-info (&optional key)
  "Show local details for the current contact or group, or for KEY.
With a prefix argument, choose from all synchronized conversations."
  (interactive (list (when current-prefix-arg (el-signal--read-chat "Signal info: "))))
  (let ((key (or key el-signal--chat
                 (and (derived-mode-p 'el-signal-inbox-mode) (tabulated-list-get-id))
                 (el-signal--read-chat "Signal info: "))))
    (unless (gethash key el-signal--chats) (user-error "Conversation unavailable"))
    (unless (buffer-live-p el-signal--info-buffer)
      (setq el-signal--info-buffer (generate-new-buffer "*Signal Info*"))
      (with-current-buffer el-signal--info-buffer (el-signal-info-mode)))
    (let ((buf el-signal--info-buffer))
      (with-current-buffer buf
        (el-signal--close-original)
        (setq el-signal--chat key el-signal--group-info nil)
        (let ((inhibit-read-only t))
          (erase-buffer)
          (insert "Loading Signal info…")))
      (el-signal--request
       "info" `((chat . ,key))
       (lambda (info err)
         (when (and (buffer-live-p buf) (equal key (buffer-local-value 'el-signal--chat buf)))
           (with-current-buffer buf
             (let ((inhibit-read-only t))
               (erase-buffer)
               (if err (insert "Conversation details unavailable.")
                 (el-signal--insert-info key info))
               (goto-char (point-min)))))))
      (unless (eq buf (current-buffer))
        (pop-to-buffer-same-window buf)))))

(defun el-signal--feedback (event)
  (let ((buf (gethash (alist-get 'chat event) el-signal--buffers))
        (ts (el-signal--message-key event)))
    (when (buffer-live-p buf)
      (with-current-buffer buf
        (when-let* ((msg (copy-alist (gethash ts el-signal--messages))))
          (dolist (field '(reactions my_reaction delivered read))
            (setf (alist-get field msg) (alist-get field event)))
          (puthash ts msg el-signal--messages)
          (el-signal--update-message ts))))))

(defun el-signal--refresh-quotes (ts msg)
  "Update loaded replies when the original TS changes or disappears."
  (maphash
   (lambda (key item)
     (when (equal ts (el-signal--message-key (alist-get 'quote item)))
       (let ((copy (copy-alist item))
             (excerpt (or (alist-get 'summary msg) (alist-get 'text msg))))
         (setf (alist-get 'quote copy)
               (if msg
                   `((ts . ,(el-signal--timestamp ts)) ,@(when (consp ts) (list (assq 'author ts)))
                     (sender . ,(alist-get 'sender msg))
                     (text . ,(substring excerpt 0 (min 180 (length excerpt)))))
                 '((unavailable . t))))
         (puthash key copy el-signal--messages)
         ;; Deletion already triggers a full render.
         (when msg (el-signal--update-message key)))))
   el-signal--messages))

(defun el-signal--change (event)
  (let* ((key (alist-get 'chat event))
         (buf (gethash key el-signal--buffers))
         (msg (alist-get 'message event))
         (ts (el-signal--message-key event)))
    (el-signal--record-chat event)
    (when (buffer-live-p buf)
      (with-current-buffer buf
        (el-signal--forget-previews ts)
        (unless msg (el-signal--forget-target ts))
        (if msg (puthash ts msg el-signal--messages)
          (remhash ts el-signal--messages))
        (unless (alist-get 'fresh event) (el-signal--refresh-quotes ts msg))
        (el-signal--update-message ts)
        (el-signal--mark-read)))
    (when (and msg (alist-get 'fresh event) (not (alist-get 'mine msg))
               (not (eq (window-buffer (selected-window)) buf)))
      (unless (assq 'unread event)
        (puthash key (1+ (gethash key el-signal--unread 0)) el-signal--unread))
      (when (and el-signal-notify (require 'notifications nil t))
        (ignore-errors (notifications-notify :title "Signal" :body "New message"))))
    (el-signal--update)))

(defun el-signal--dispatch (process obj)
  (if-let* ((id (alist-get 'id obj)))
      (let ((cb (gethash id el-signal--callbacks)) (err (alist-get 'error obj)))
        (remhash id el-signal--callbacks)
        (when err (message "Signal: %s" err))
        (when cb (funcall cb (alist-get 'result obj) err)))
    (pcase (alist-get 'event obj)
      ("unlock"
       (if (equal (alist-get 'protocol obj) el-signal--protocol-version)
           (run-at-time 0 nil #'el-signal--unlock process (alist-get 'new obj))
         (process-send-eof process)
         (message "Signal: incompatible helper. Run M-x el-signal-build and restart.")))
      ("qr" (el-signal--show-qr (alist-get 'rows obj)))
      ("status"
       (el-signal--close-qr)
       (setq el-signal--status (alist-get 'state obj))
       (when (equal el-signal--status "Connected")
         (maphash (lambda (_ buf)
                    (when (buffer-live-p buf)
                      (with-current-buffer buf (el-signal--render))))
                  el-signal--buffers))
       (force-mode-line-update t))
      ("inbox" (el-signal--load-inbox (alist-get 'chats obj)))
      ("removed"
       (el-signal--hide-chat (alist-get 'chat obj))
       (el-signal--update))
      ("change" (el-signal--change obj))
      ("feedback" (el-signal--feedback obj))
      ("timer" (el-signal--countdown-started obj))
      ((or "typing" "read") (el-signal--activity obj))
      ("unlinked" (el-signal--clear) (message "Signal device unlinked"))
      ((or "warning" "error") (message "Signal: %s" (alist-get 'message obj))))))

(defun el-signal--clear ()
  (el-signal--stop-countdowns)
  (when-let* ((inbox (el-signal--current-inbox)))
    (dolist (top (get-buffer-window-list inbox nil t))
      (when-let* ((bottom (el-signal--chat-window top)))
        (when (eq bottom (selected-window)) (select-window top))
        (delete-window bottom))))
  (maphash (lambda (_ buf) (when (buffer-live-p buf) (kill-buffer buf))) el-signal--buffers)
  (clrhash el-signal--buffers)
  (el-signal--close-qr)
  (el-signal--load-inbox nil)
  (when (and (buffer-live-p el-signal--inbox-buffer)
             (not (equal (buffer-name el-signal--inbox-buffer) el-signal--inbox)))
    (kill-buffer el-signal--inbox-buffer)))

(defun el-signal--sentinel (process _event)
  (when (and (eq process el-signal--process) (not (process-live-p process)))
    (setq el-signal--process nil el-signal--status "Disconnected")
    (unwind-protect
        (progn
          (el-signal--stop-audio t)
          (maphash (lambda (_ cb) (ignore-errors (funcall cb nil "Disconnected")))
                   el-signal--callbacks))
      (clrhash el-signal--callbacks)
      (el-signal--clear)
      (force-mode-line-update t))))

(defvar no-littering-var-directory)

(defun el-signal--data-directory ()
  (file-name-as-directory
   (expand-file-name
    (or el-signal-data-directory
        (expand-file-name "el-signal/" (if (bound-and-true-p no-littering-var-directory)
                                           no-littering-var-directory
                                         (locate-user-emacs-file "var/")))))))

(defun el-signal--legacy-directory ()
  "Where earlier versions kept the database: the platform data directory."
  (file-name-as-directory
   (expand-file-name "el-signal"
                     (if (eq system-type 'darwin) "~/Library/Application Support"
                       (or (getenv "XDG_DATA_HOME") "~/.local/share")))))

(defun el-signal--migrate-data (dir &optional program)
  "Offer to move an existing device from the legacy location into DIR.
Never start an empty database while a linked device exists elsewhere:
that would ask for a new passphrase and link a second device."
  (let ((old (el-signal--legacy-directory)))
    (dolist (location (list old dir))
      (when (and (not (file-exists-p (expand-file-name "device.sqlite" location)))
                 (cl-some (lambda (name) (file-exists-p (expand-file-name name location)))
                          '("device.sqlite-wal" "device.sqlite-journal")))
        (user-error "Incomplete Signal device in %s. Found a journal without its database"
                    (abbreviate-file-name location))))
    (when (and (not (equal (file-truename old) (file-truename dir)))
               (file-exists-p (expand-file-name "device.sqlite" old))
               (not (file-exists-p (expand-file-name "device.sqlite" dir))))
      (unless (yes-or-no-p (format "Move your Signal device from %s to %s? "
                                   (abbreviate-file-name old) (abbreviate-file-name dir)))
        (user-error "Kept the device in %s.  Set `el-signal-data-directory' to use it there"
                    (abbreviate-file-name old)))
      (when (and (file-directory-p dir)
                 (directory-files dir nil directory-files-no-dot-files-regexp))
        (user-error "Signal destination must be empty"))
      (with-temp-buffer
        (unless (eq 0 (call-process (or program (el-signal--program)) nil '(t t) nil
                                    "--migrate" (directory-file-name old)
                                    (directory-file-name dir)))
          (user-error "Signal device move failed. %s" (string-trim (buffer-string)))))
      (message "Signal device moved to %s" (abbreviate-file-name dir)))))

(defconst el-signal--source-directory
  (file-name-directory (or load-file-name buffer-file-name default-directory))
  "Directory el-signal was loaded from.
It also holds the Rust source when el-signal is installed from git.")

(defun el-signal--release-binary ()
  (expand-file-name "target/release/el-signal-rs" el-signal--source-directory))

(defun el-signal--source-files ()
  "Files whose changes require rebuilding the helper, or nil without a source tree."
  (let ((manifest (expand-file-name "Cargo.toml" el-signal--source-directory))
        (src (expand-file-name "src" el-signal--source-directory)))
    (when (file-exists-p manifest)
      (append (list manifest (expand-file-name "Cargo.lock" el-signal--source-directory))
              (when (file-directory-p src)
                (directory-files-recursively src "\\.\\(?:rs\\|sql\\|toml\\)\\'"))))))

(defun el-signal--release-stale-p ()
  "Return `missing' or `stale' when the release helper needs building."
  (let ((binary (el-signal--release-binary)))
    (cond ((not (file-executable-p binary)) 'missing)
          ((cl-some (lambda (file) (file-newer-than-file-p file binary))
                    (el-signal--source-files))
           'stale))))

(defun el-signal--cargo ()
  ;; GUI Emacs on macOS often lacks ~/.cargo/bin on its PATH.
  (or (executable-find "cargo")
      (let ((cargo (expand-file-name "~/.cargo/bin/cargo")))
        (and (file-executable-p cargo) cargo))
      (user-error "Install Rust with rustup or add cargo to `exec-path'")))

;;;###autoload
(defun el-signal-build (&optional then)
  "Compile the Rust helper in release mode with cargo.
Run THEN, a function of no arguments, after a successful build."
  (interactive)
  (unless (el-signal--source-files)
    (user-error "No Rust source next to el-signal.el; install el-signal-rs instead"))
  (let* ((default-directory el-signal--source-directory)
         (buf (compilation-start
               (mapconcat #'shell-quote-argument
                          (list (el-signal--cargo) "build" "--release" "--locked") " ")
               nil (lambda (_) "*el-signal build*"))))
    (when then
      (with-current-buffer buf
        (add-hook 'compilation-finish-functions
                  (lambda (_buf status)
                    (when (string-prefix-p "finished" status) (funcall then)))
                  nil t)))
    buf))

(defun el-signal--program ()
  "Return the helper to run, or nil after starting a build that will retry."
  (cond
   (el-signal-program el-signal-program)
   ((el-signal--source-files)
    (pcase (el-signal--release-stale-p)
      ('missing
       (if (yes-or-no-p "Build the Signal helper in release mode with cargo now? ")
           (progn (el-signal-build #'el-signal) nil)
         (user-error "Run M-x el-signal-build or set `el-signal-program'")))
      ('stale
       (if (yes-or-no-p "The Signal helper is older than its source.  Rebuild it now? ")
           (progn (el-signal-build #'el-signal) nil)
         (el-signal--release-binary)))
      (_ (el-signal--release-binary))))
   ((executable-find "el-signal-rs"))
   (t (user-error "Cannot find el-signal-rs.  Set `el-signal-program'"))))

(defun el-signal--confirm-discard ()
  (when (and (cl-some (lambda (buf)
                        (and (buffer-live-p buf)
                             (with-current-buffer buf (not (string-empty-p (el-signal--draft))))))
                      (hash-table-values el-signal--buffers))
             (not (yes-or-no-p "Discard unsent Signal drafts? ")))
    (user-error "Cancelled")))

(defun el-signal-disconnect ()
  "Close chat buffers and stop the backend without unlinking."
  (interactive)
  (el-signal--confirm-discard)
  (let ((process el-signal--process))
    ;; Reject any final bytes already in flight before clearing plaintext.
    (setq el-signal--process nil el-signal--status "Disconnected")
    (clrhash el-signal--callbacks)
    (unwind-protect (el-signal--clear)
      (when (process-live-p process) (process-send-eof process)))))

(defun el-signal-unlink ()
  "Revoke this linked device and archive its encrypted database."
  (interactive)
  (unless (equal el-signal--status "Connected") (user-error "Connect to Signal first"))
  (when (yes-or-no-p "Unlink this Emacs device from Signal? ")
    (el-signal--confirm-discard)
    (el-signal--request "unlink")))

;;;###autoload
(cl-defun el-signal ()
  "Start Signal or switch to the inbox of the running client."
  (interactive)
  (unless (process-live-p el-signal--process)
    (let ((program (el-signal--program)))
      ;; A build was started; it calls `el-signal' again when it succeeds.
      (unless program (cl-return-from el-signal))
      (el-signal--clear)
      (let ((default-directory (expand-file-name "~/"))
            (dir (el-signal--data-directory)))
        (el-signal--migrate-data dir program)
        (setq el-signal--process
              (make-process :name "el-signal"
                            :command (list program (directory-file-name dir))
                            :buffer nil :connection-type 'pipe :coding 'utf-8-unix
                            :stderr (make-pipe-process :name "el-signal-stderr"
                                                       :noquery t :filter #'ignore)
                            :noquery t :filter #'el-signal--filter
                            :sentinel #'el-signal--sentinel)
              el-signal--status "Starting")))
    (unless global-mode-string (setq global-mode-string '("")))
    (add-to-list 'global-mode-string 'el-signal--indicator t))
  (el-signal-inbox))

;;;###autoload
(defun el-signal-link ()
  "Start linking a new device or restore the existing linked session."
  (interactive)
  (el-signal))

(provide 'el-signal)
;;; el-signal.el ends here
