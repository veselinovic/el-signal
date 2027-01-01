;;; el-signal-media.el --- Signal attachment controls and image previews  -*- lexical-binding: t; -*-

;; Copyright (C) 2026 el-signal contributors
;; SPDX-License-Identifier: AGPL-3.0-only

;;; Code:

(require 'button)
(require 'cl-lib)
(require 'image)
(require 'image-mode)
(require 'subr-x)
(require 'el-signal-audio)
(require 'el-signal-protocol)
(defvar el-signal--chat)
(defvar el-signal--messages)
(declare-function el-signal--update-message "el-signal" (ts))
(declare-function el-signal--private "el-signal" ())
(declare-function el-signal--save-attachment "el-signal" (ts index))

(defvar-local el-signal--image-owner nil)
(defvar-local el-signal--original nil "Pair of message key (nil for avatars) and image buffer.")
(defvar-local el-signal--preview-queue nil)
(defvar-local el-signal--previews nil
  "Alist mapping (message-key . index) to an image, nil while loading, or `failed'.")

(defun el-signal--forget-previews (&optional ts)
  "Release cached images and invalidate pending requests for TS or the whole chat."
  (when (el-signal--audio-here-p ts) (el-signal--stop-audio t))
  (when (or (null ts) (equal ts (car el-signal--original)))
    (el-signal--close-original))
  (setq el-signal--preview-queue
        (and ts (cl-delete ts el-signal--preview-queue :key #'car :test #'equal)))
  (dolist (entry el-signal--previews)
    (when (or (not ts) (equal ts (caar entry)))
      (when (consp (cdr entry))
        (el-signal--stop-animation (cdr entry))
        (image-flush (cdr entry) t))
      (setq el-signal--previews (delq entry el-signal--previews)))))

(defun el-signal--stop-animation (image)
  "Cancel the animation timer of IMAGE, if any."
  (when-let* ((timer (image-animate-timer image)))
    (cancel-timer timer)))

(defun el-signal--preview-image (data)
  "Create an image from decoded preview DATA and animate it if it has frames."
  (let* ((gif (and (string-prefix-p "GIF8" data) (image-type-available-p 'gif)))
         (image (create-image data (if gif 'gif 'png) t)))
    (when (and gif (image-multi-frame-p image))
      (image-animate image 0 t))
    image))

(defun el-signal--clip-converter ()
  "Return ffmpeg when Giphy clips can be shown as animated GIFs."
  (and (image-type-available-p 'gif) (executable-find "ffmpeg")))

(defun el-signal--inline-p (index item)
  "Non-nil if attachment INDEX of ITEM gets an inline preview."
  (or (memq index (alist-get 'previews item))
      (and (memq index (alist-get 'clips item)) (el-signal--clip-converter))))

(defun el-signal--preview (key)
  "Fetch the thumbnail for KEY after the transcript is ready."
  (let ((buf (current-buffer))
        (entry (cons key nil)))
    (push entry el-signal--previews)
    (condition-case nil
        (el-signal--request
         "preview" `((chat . ,el-signal--chat) (ts . ,(car key)) (index . ,(cdr key))
                     ,@(and (image-type-available-p 'gif) '((animate . t)))
                     ,@(when-let* ((ffmpeg (el-signal--clip-converter)))
                         `((ffmpeg . ,(expand-file-name ffmpeg)))))
         (lambda (data err)
           (when (buffer-live-p buf)
             (with-current-buffer buf
               (when (memq entry el-signal--previews)
                 (setcdr entry (or (and (not err)
                                        (ignore-errors
                                          (el-signal--preview-image
                                           (base64-decode-string data))))
                                   'failed))
                 (el-signal--update-message (car key)))))))
      (error (setq el-signal--previews (delq entry el-signal--previews))))))

(defun el-signal--close-original ()
  "Discard the current buffer's full-size image."
  (when-let* ((viewer (cdr el-signal--original))
              ((buffer-live-p viewer)))
    (dolist (win (get-buffer-window-list viewer nil t))
      (set-window-buffer win (current-buffer)))
    (kill-buffer viewer))
  (setq el-signal--original nil))

(defun el-signal--quit-image ()
  "Close the image and return to its chat or Info buffer."
  (interactive)
  (if (buffer-live-p el-signal--image-owner)
      (with-current-buffer el-signal--image-owner (el-signal--close-original))
    (kill-current-buffer)))

(defun el-signal--show-original (window ts data)
  "Display base64 DATA at original size in WINDOW.
TS is the message key, or nil for an avatar."
  (let ((owner (current-buffer))
        (viewer (generate-new-buffer "*Signal image*")))
    (el-signal--close-original)
    (unwind-protect
        (progn
          (with-current-buffer viewer
            (set-buffer-multibyte nil)
            (el-signal--private)
            (insert (base64-decode-string data))
            (goto-char (point-min))
            (set-buffer-modified-p nil)
            (let ((image-auto-resize nil)
                  (image-auto-resize-on-window-resize nil)
                  (image-use-external-converter nil)
                  (max-image-size nil))
              (image-mode))
            (unless (eq major-mode 'image-mode)
              (error "Cannot display this format in Emacs"))
            (el-signal--private)
            (setq-local el-signal--image-owner owner
                        image-auto-resize nil
                        image-auto-resize-on-window-resize nil
                        max-image-size nil)
            (use-local-map (copy-keymap image-mode-map))
            (keymap-local-set "q" #'el-signal--quit-image)
            (add-hook 'kill-buffer-hook
                      (lambda ()
                        (when-let* ((image (get-text-property (point-min) 'display)))
                          (image-flush image t))) nil t))
          (set-window-buffer window viewer)
          (setq el-signal--original (cons ts viewer)))
      (unless (eq (cdr el-signal--original) viewer)
        (kill-buffer viewer)))))

(defun el-signal--open-original (ts index item)
  "Open the original file for ITEM only while its chat is still visible."
  (let ((buf (current-buffer))
        (win (selected-window)))
    (el-signal--request
     "open_image" `((chat . ,el-signal--chat) (ts . ,ts) (index . ,index))
     (lambda (data err)
       (when (and (not err) (window-live-p win) (eq (window-buffer win) buf))
         (with-current-buffer buf
           ;; Feedback copies the message alist but shares its attachment lists.
           (when-let* ((current (gethash ts el-signal--messages))
                       (indices (or (alist-get 'images item) (alist-get 'previews item)))
                       ((eq indices (or (alist-get 'images current)
                                        (alist-get 'previews current)))))
             (condition-case nil
                 (el-signal--show-original win ts data)
               (error (message "Signal: cannot display original. Use Save attachment."))))))))))

(defun el-signal--attachments (ts item)
  "Insert attachment controls and return the first missing preview key."
  (let (next)
    (dotimes (i (or (alist-get 'files item) 0))
      (let* ((index i)
             (save (lambda (_) (el-signal--save-attachment ts index)))
             (open (lambda (_) (el-signal--open-original ts index item)))
             (key (cons ts index))
             (entry (assoc key el-signal--previews)))
        (when (and (el-signal--inline-p index item)
                   (display-images-p) (image-type-available-p 'png))
          (cond
           ((eq (cdr entry) 'failed)
            (insert-text-button "Retry image"
                                'action (lambda (_)
                                          (setq el-signal--previews (delq entry el-signal--previews))
                                          (el-signal--update-message ts)))
            (insert "  "))
           ((cdr entry)
            (insert-text-button "[Image]" 'display (cdr entry)
                                'action open
                                'help-echo "Open image at original size")
            (insert "\n"))
           ((equal el-signal--status "Connected")
            (unless (or entry next) (setq next key))
            (insert (propertize "Loading…  " 'face 'el-signal-muted)))))
        (when (and (memq index (alist-get 'images item))
                   (display-images-p) (not (consp (cdr entry))))
          (insert-text-button "Open original" 'action open)
          (insert "  "))
        (when (memq index (alist-get 'audio item))
          (if (and (el-signal--audio-here-p ts)
                   (= index (el-signal--playback-index el-signal--audio)))
              (let ((session el-signal--audio))
                (when (el-signal--playback-started session)
                  (insert-text-button (if (el-signal--playback-process session) "Ⅱ Pause" "▶ Resume")
                                      'action (lambda (_) (el-signal--audio-toggle session)))
                  (insert "  "))
                (insert-text-button "■ Stop" 'action (lambda (_) (el-signal--stop-audio))))
            (insert-text-button "▶ Play" 'action (lambda (_) (el-signal--play-audio ts index))))
          (insert "  ")
          (insert-text-button (format "%g×" (el-signal--audio-speed ts index))
                              'help-echo "Choose playback speed"
                              'action (lambda (_) (el-signal--choose-speed ts index)))
          (insert "  "))
        (insert-text-button (format "Save attachment %d" (1+ index)) 'action save)
        (when (and (el-signal--audio-here-p ts)
                   (= index (el-signal--playback-index el-signal--audio))
                   (el-signal--playback-started el-signal--audio))
          (el-signal--insert-progress el-signal--audio))
        (insert "\n")))
    next))

(defun el-signal--next-preview ()
  (when (and el-signal--preview-queue (equal el-signal--status "Connected")
             (not (rassq nil el-signal--previews)))
    (el-signal--preview (pop el-signal--preview-queue))))

(provide 'el-signal-media)
;;; el-signal-media.el ends here
