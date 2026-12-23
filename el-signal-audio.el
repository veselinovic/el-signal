;;; el-signal-audio.el --- Voice note playback and waveform controls  -*- lexical-binding: t; -*-

;; Copyright (C) 2026 el-signal contributors
;; SPDX-License-Identifier: AGPL-3.0-only

;;; Code:

(require 'button)
(require 'cl-lib)
(require 'subr-x)
(require 'el-signal-protocol)
(defvar el-signal--chat)
(declare-function el-signal--update-message "el-signal" (ts))

(defconst el-signal--audio-rates '(0.5 1 1.5 2 2.5 3))
(defvar-local el-signal--audio-speeds nil "Playback rates keyed by (message-key . index).")
(cl-defstruct el-signal--playback buffer ts index directory process speed started (offset 0)
              duration probe timer bar wave waveform)
(defvar el-signal--audio nil "Current playback or pending audio download.")

(defun el-signal--audio-here-p (ts)
  (and el-signal--audio
       (eq (current-buffer) (el-signal--playback-buffer el-signal--audio))
       (or (null ts) (equal ts (el-signal--playback-ts el-signal--audio)))))

(defun el-signal--stop-audio (&optional quiet)
  "Cancel playback and remove the private download.  QUIET skips redisplay."
  (when-let* ((session el-signal--audio))
    ;; Invalidate both the download callback and sentinel before stopping.
    (setq el-signal--audio nil)
    (when-let* ((timer (el-signal--playback-timer session))) (cancel-timer timer))
    (dolist (proc (list (el-signal--playback-process session) (el-signal--playback-probe session)
                        (el-signal--playback-wave session)))
      (when (and proc (process-live-p proc)) (delete-process proc)))
    (condition-case nil
        (delete-directory (el-signal--playback-directory session) t)
      (file-error (message "Signal: could not remove temporary audio directory")))
    (unless quiet
      (when-let* ((buf (el-signal--playback-buffer session))
                  ((buffer-live-p buf)))
        (with-current-buffer buf
          (el-signal--update-message (el-signal--playback-ts session)))))))

(defun el-signal--audio-player ()
  (or (executable-find "ffplay")
      (user-error "Install FFmpeg and add ffplay to Emacs exec-path")))

(defconst el-signal--audio-input-options
  '( "-protocol_whitelist" "file"
           "-format_whitelist" "ogg,mov,mp4,m4a,3gp,3g2,mj2,mp3,aac,wav,flac,matroska,webm,amr,aiff"))

(defun el-signal--audio-command (file speed offset)
  "Play FILE at SPEED from OFFSET seconds, preserving pitch."
  (let ((filter (if (> speed 2)
                    (format "atempo=2,atempo=%g" (/ speed 2.0))
                  (format "atempo=%g" speed))))
    (append
     (list (el-signal--audio-player)
           "-hide_banner" "-nostats" "-nodisp" "-autoexit" "-vn" "-loglevel" "error"
           "-af" filter)
     el-signal--audio-input-options
     (when (> offset 0) (list "-ss" (format "%.3f" offset)))
     (list "-i" file))))

(defun el-signal--start-player (session)
  (let ((default-directory (el-signal--playback-directory session))
        failed)
    (let ((command (el-signal--audio-command
                    (expand-file-name "audio" default-directory)
                    (el-signal--playback-speed session)
                    (el-signal--playback-offset session))))
      (setf (el-signal--playback-started session) (float-time)
            (el-signal--playback-process session)
            (make-process
             :name "signal-audio" :command command :connection-type 'pipe
             :noquery t :filter (lambda (_ _output) (setq failed t))
             :sentinel
             (lambda (proc _event)
               (when (and (eq session el-signal--audio)
                          (eq proc (el-signal--playback-process session))
                          (not (process-live-p proc)))
                 (el-signal--stop-audio)
                 (when (or failed (not (zerop (process-exit-status proc))))
                   (message "Signal: cannot play audio. Use Save attachment.")))))))))

(defconst el-signal--audio-bar-width 20)

(defconst el-signal--wave-glyphs "▁▂▃▄▅▆▇█")
(defconst el-signal--wave-rate 500 "Samples per second decoded for the waveform.")
(defconst el-signal--wave-limit (* 4 1024 1024) "Largest decoded waveform in bytes.")

(defun el-signal--waveform (samples width)
  "Summarise unsigned 8-bit SAMPLES as WIDTH block glyphs.
Each glyph is the loudness (RMS) of one slice relative to the loudest,
on a square-root scale so quiet speech stays visible.
Return nil for clips that are too short or silent."
  (let ((n (length samples)))
    (when (>= n width)
      (let ((levels (make-vector width 0.0)))
        (dotimes (i width)
          (let ((start (/ (* i n) width))
                (end (/ (* (1+ i) n) width))
                (sum 0))
            (cl-loop for j from start below end
                     do (let ((d (- (aref samples j) 128))) (cl-incf sum (* d d))))
            (aset levels i (sqrt (/ (float sum) (max 1 (- end start)))))))
        (let ((peak (seq-max levels)))
          (when (> peak 0)
            (mapconcat (lambda (level)
                         (string (aref el-signal--wave-glyphs
                                       (min 7 (floor (* 8 (sqrt (/ level peak))))))))
                       levels "")))))))

(defun el-signal--audio-waveform (session)
  "Decode the local clip with ffmpeg and draw its waveform into the bar."
  (when-let* ((program (executable-find "ffmpeg")))
    (let ((chunks nil) (size 0)
          (default-directory (el-signal--playback-directory session)))
      (setf (el-signal--playback-wave session)
            (make-process
             :name "signal-waveform" :noquery t :connection-type 'pipe :coding 'binary
             :command (append (list program "-nostdin" "-v" "quiet")
                              el-signal--audio-input-options
                              (list "-i" (expand-file-name "audio" default-directory)
                                    ;; Rectify before downsampling so the resampler averages
                                    ;; loudness instead of filtering out speech frequencies.
                                    "-vn" "-af" (format "aformat=channel_layouts=mono,aeval=exprs=abs(val(0)),aresample=%d"
                                                         el-signal--wave-rate)
                                    "-f" "u8" "-"))
             :filter (lambda (proc chunk)
                       (cl-incf size (length chunk))
                       (if (> size el-signal--wave-limit)
                           (delete-process proc)
                         (push chunk chunks)))
             :sentinel
             (lambda (proc _event)
               (when (and (eq session el-signal--audio) (eq (process-status proc) 'exit)
                          (zerop (process-exit-status proc)))
                 (when-let* ((wave (el-signal--waveform
                                    (apply #'concat (nreverse chunks)) el-signal--audio-bar-width))
                             (buf (el-signal--playback-buffer session))
                             ((buffer-live-p buf)))
                   (setf (el-signal--playback-waveform session) wave)
                   (with-current-buffer buf
                     (el-signal--update-message (el-signal--playback-ts session)))))))))))

(defun el-signal--audio-position (session)
  "Estimate the source position in seconds, accounting for playback speed."
  (let ((pos (el-signal--playback-offset session)))
    (when (el-signal--playback-process session)
      (cl-incf pos (* (el-signal--playback-speed session)
                      (max 0 (- (float-time) (el-signal--playback-started session))))))
    (min pos (or (el-signal--playback-duration session) pos))))

(defun el-signal--audio-clock (seconds)
  (if seconds (format "%02d:%02d" (/ (floor seconds) 60) (% (floor seconds) 60))
    "--:--"))

(defun el-signal--audio-tick (session)
  "Update just the progress line, leaving point and the composer alone."
  (when-let* (((eq session el-signal--audio))
              (bar (el-signal--playback-bar session))
              (buf (marker-buffer bar)))
    (with-current-buffer buf
      (when (eq (get-text-property bar 'el-signal-progress) session)
        (let* ((pos (el-signal--audio-position session))
               (duration (el-signal--playback-duration session))
               (end (+ bar el-signal--audio-bar-width))
               (filled (if duration (floor (* el-signal--audio-bar-width (/ pos duration))) 0))
               (label (format "%s / %s" (el-signal--audio-clock pos)
                              (el-signal--audio-clock duration))))
          (with-silent-modifications
            (subst-char-in-region bar (+ bar filled) ?─ ?━ t)
            (subst-char-in-region (+ bar filled) end ?━ ?─ t)
            ;; A waveform keeps its glyphs, so dim the part not yet played.
            (put-text-property bar (+ bar filled) 'face 'el-signal-incoming)
            (put-text-property (+ bar filled) end 'face
                               (if (el-signal--playback-waveform session)
                                   'el-signal-muted 'el-signal-incoming))
            (put-text-property (+ end 2) (+ end 15)
                               'display label)))))))

(defun el-signal--audio-probe (session)
  "Read the local clip duration asynchronously when ffprobe is available."
  (when-let* ((program (executable-find "ffprobe")))
    (let ((output "")
          (default-directory (el-signal--playback-directory session)))
      (setf (el-signal--playback-probe session)
            (make-process
             :name "signal-duration" :noquery t :connection-type 'pipe
             :command (append (list program "-v" "quiet" "-show_entries" "format=duration"
                                    "-of" "default=noprint_wrappers=1:nokey=1")
                              el-signal--audio-input-options
                              (list "-i" (expand-file-name "audio" default-directory)))
             :filter (lambda (_ chunk) (setq output (concat output chunk)))
             :sentinel
             (lambda (proc _event)
               (when (and (eq session el-signal--audio) (eq (process-status proc) 'exit)
                          (zerop (process-exit-status proc)))
                 (let ((duration (float (string-to-number output))))
                   (when (> duration 0)
                     (setf (el-signal--playback-duration session) duration)
                     (el-signal--audio-tick session))))))))))

(defun el-signal--audio-move (session position play)
  "Move SESSION to POSITION, reusing its download.  Resume if PLAY is non-nil."
  (when-let* ((proc (el-signal--playback-process session)))
    ;; Ignore the old player's sentinel during a pause, seek or speed change.
    (setf (el-signal--playback-process session) nil)
    (when (process-live-p proc) (delete-process proc)))
  (setf (el-signal--playback-offset session) position)
  (when play
    (condition-case err
        (el-signal--start-player session)
      (error (el-signal--stop-audio)
             (signal (car err) (cdr err)))))
  (el-signal--audio-tick session))

(defun el-signal--audio-toggle (session)
  (when (eq session el-signal--audio)
    (el-signal--audio-move session (el-signal--audio-position session)
                           (not (el-signal--playback-process session)))
    (el-signal--update-message (el-signal--playback-ts session))))

(defun el-signal--audio-seek (button)
  (let* ((session (get-text-property button 'el-signal-progress))
         (duration (el-signal--playback-duration session)))
    (unless duration (user-error "Audio duration unavailable"))
    (when (eq session el-signal--audio)
      (el-signal--audio-move
       session (* duration (/ (float (- button (button-start button))) el-signal--audio-bar-width))
       (el-signal--playback-process session)))))

(defun el-signal--insert-progress (session)
  (insert "\n")
  (setf (el-signal--playback-bar session) (point-marker))
  (insert-text-button (or (el-signal--playback-waveform session)
                          (make-string el-signal--audio-bar-width ?─))
                      'el-signal-progress session 'action #'el-signal--audio-seek
                      'face 'el-signal-incoming 'help-echo "Click or press RET to seek")
  (insert "  00:00 / --:--")
  (el-signal--audio-tick session))

(defun el-signal--audio-speed (ts index)
  (or (alist-get (cons ts index) el-signal--audio-speeds nil nil #'equal) 1))

(defun el-signal--choose-speed (ts index)
  "Select playback speed for attachment INDEX of TS, including during play."
  (let* ((current (el-signal--audio-speed ts index))
         (choices (mapcar #'number-to-string el-signal--audio-rates))
         (speed (string-to-number
                 (completing-read "Playback speed: " choices nil t nil nil
                                  (number-to-string current)))))
    (unless (= current speed)
      (setf (alist-get (cons ts index) el-signal--audio-speeds nil nil #'equal) speed)
      (when (and (el-signal--audio-here-p ts)
                 (= index (el-signal--playback-index el-signal--audio)))
        (let ((position (el-signal--audio-position el-signal--audio)))
          (setf (el-signal--playback-speed el-signal--audio) speed)
          (when (el-signal--playback-process el-signal--audio)
            (el-signal--audio-move el-signal--audio position t))))
      (el-signal--update-message ts))))

(defun el-signal--play-audio (ts index)
  "Download and play attachment INDEX of message TS on explicit request."
  (el-signal--audio-player)
  (el-signal--stop-audio)
  (let* ((dir (make-temp-file "el-signal-audio-" t))
         (file (expand-file-name "audio" dir))
         (session (make-el-signal--playback :buffer (current-buffer) :ts ts
                                            :index index :directory dir
                                            :speed (el-signal--audio-speed ts index)))
         requested)
    (setq el-signal--audio session)
    (unwind-protect
        (progn
          (el-signal--update-message ts)
          (el-signal--request
           "download" `((chat . ,el-signal--chat) (ts . ,ts) (index . ,index) (path . ,file))
           (lambda (_ err)
             (when (eq session el-signal--audio)
               (if err (el-signal--stop-audio)
                 (condition-case nil
                     (progn
                       (el-signal--start-player session)
                       (with-current-buffer (el-signal--playback-buffer session)
                         (el-signal--update-message ts)
                         (ignore-errors (el-signal--audio-probe session))
                         (ignore-errors (el-signal--audio-waveform session))
                         (setf (el-signal--playback-timer session)
                               (run-at-time 0.25 0.25 #'el-signal--audio-tick session))))
                   (error (el-signal--stop-audio)
                          (message "Signal: could not start ffplay")))))))
          (setq requested t))
      (unless requested (el-signal--stop-audio)))))

(add-hook 'kill-emacs-hook (lambda () (el-signal--stop-audio t)))

(provide 'el-signal-audio)
;;; el-signal-audio.el ends here
