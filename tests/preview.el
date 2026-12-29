;;; preview.el --- Standalone offline UI preview -*- lexical-binding: t; -*-

;; Copyright (C) 2026 el-signal contributors
;; SPDX-License-Identifier: AGPL-3.0-only

;; Run via make demo in a fresh Emacs. This fixture never starts the helper.
(require 'el-signal)

(when (or el-signal--process (get-buffer el-signal--inbox))
  (user-error "Start the offline preview in a fresh Emacs with make demo"))

(defun el-signal-preview--time (minute)
  (* 1000 (time-convert (encode-time 0 minute 21 15 12 2026) 'integer)))

(defconst el-signal-preview--messages
  `(((sender . "Anna") (ts . ,(el-signal-preview--time 42))
     (text . "Are we still meeting tomorrow?"))
    ((sender . "You") (ts . ,(el-signal-preview--time 43)) (mine . t) (read . 1) (delivered . 1)
     (quote . ((sender . "Anna") (ts . ,(el-signal-preview--time 42))
               (text . "Are we still meeting tomorrow?")))
     (reactions . ("👍"))
     (text . "Yes, same place as last time."))
    ((sender . "Anna") (ts . ,(el-signal-preview--time 44))
     (text . "Perfect, see you then!"))))

(defconst el-signal-preview--chats
  (cl-loop for name in '("Anna" "Thomas" "Family" "Dev group" "Note to self")
           for minute downfrom 44
           collect `((name . ,name) (chat . ,(concat "preview-" name))
                     (last . ((ts . ,(el-signal-preview--time minute))
                              (text . ,(if (= minute 44) "Perfect, see you then!" "")))))))

(defun el-signal-preview--request (op &optional args cb)
  (pcase op
    ("info"
     (let* ((key (alist-get 'chat args))
            (name (el-signal--chat-name key)))
       (funcall cb
                (if (member name '("Family" "Dev group"))
                    `((kind . "group") (name . ,name) (description . "Offline preview")
                      (revision . 4) (timer . 86400)
                      (members . (((person . ((name . "You") (id . "preview-me")))
                                   (role . "Administrator") (joined . 1))
                                  ((person . ((name . "Anna") (id . "preview-Anna")))
                                   (role . "Default") (joined . 3)))))
                  `((kind . "contact") (name . ,name) (timer . 0)
                    (about . "Offline preview") (shared_groups . ("Family" "Dev group"))))
                nil)))
    ("history" (funcall cb (when (equal "preview-Anna" (alist-get 'chat args))
                             el-signal-preview--messages) nil))
    ("refresh" (funcall cb el-signal-preview--chats nil))
    (_ (user-error "Offline preview"))))

(advice-add 'el-signal--request :override #'el-signal-preview--request)
(advice-add 'el-signal :override #'el-signal-inbox)
(setq el-signal--status "Offline preview")
(el-signal-inbox)
(el-signal--load-inbox el-signal-preview--chats)
(el-signal-open-chat "preview-Anna")
(insert "See you tomorrow!")
(puthash "preview-Anna" 2 el-signal--unread)
(el-signal--update)

;;; preview.el ends here
