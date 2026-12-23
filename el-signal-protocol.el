;;; el-signal-protocol.el --- Signal helper transport and message keys  -*- lexical-binding: t; -*-

;; Copyright (C) 2026 el-signal contributors
;; SPDX-License-Identifier: AGPL-3.0-only

;;; Code:

(require 'cl-lib)
(require 'json)
(require 'subr-x)
(declare-function el-signal--dispatch "el-signal" (process obj))

(defconst el-signal--protocol-version 3)
(defvar el-signal--process nil)
(defvar el-signal--status "Disconnected")
(defvar el-signal--next-id 0)
(defvar el-signal--callbacks (make-hash-table :test 'eql))

(defun el-signal--request (op &optional args callback)
  (unless (process-live-p el-signal--process)
    (user-error "Run M-x el-signal to connect"))
  (let* ((id (cl-incf el-signal--next-id))
         (wire (concat (json-serialize (append `((id . ,id) (op . ,op)) args)) "\n")))
    (when callback (puthash id callback el-signal--callbacks))
    (unwind-protect
        (condition-case err
            (process-send-string el-signal--process wire)
          (error (remhash id el-signal--callbacks)
                 (signal (car err) (cdr err))))
      (when (equal op "unlock") (clear-string wire)))))

(defvar el-signal-send-read-receipts)

(defun el-signal--receipt-policy (enabled)
  "Confirm whether the helper may send queued direct read receipts."
  (el-signal--request "receipt_policy" `((enabled . ,(if enabled t :false)))))

(defun el-signal--unlock (process new)
  (when (and (eq process el-signal--process) (process-live-p process))
    (condition-case nil
        (let ((key (read-passwd (if new "Create Signal database passphrase: "
                                  "Signal database passphrase: ") new)))
          (unwind-protect
              (when (eq process el-signal--process)
                (el-signal--request
                 "unlock" `((passphrase . ,key))
                 (lambda (_result err)
                   (when (and (not err) (eq process el-signal--process))
                     (el-signal--receipt-policy el-signal-send-read-receipts)))))
            (clear-string key)))
      (quit (when (process-live-p process) (process-send-eof process))))))

(defun el-signal--message-key (item)
  "Identify ITEM by its timestamp and stable author, including in group chats."
  (let ((ts (alist-get 'ts item)) (author (alist-get 'author item)))
    (if (and ts author) `((ts . ,ts) (author . ,author)) ts)))

(defun el-signal--timestamp (key)
  "Extract a timestamp from KEY, including legacy numeric keys."
  (if (consp key) (alist-get 'ts key) key))

(defun el-signal--earlier-p (a b)
  (let ((ta (el-signal--timestamp a)) (tb (el-signal--timestamp b)))
    (if (= ta tb)
        (string< (or (and (consp a) (alist-get 'author a)) "")
                 (or (and (consp b) (alist-get 'author b)) ""))
      (< ta tb))))

(defun el-signal--filter (process chunk)
  ;; Accumulate fragments and concatenate only once per JSON line. An
  ;; original image can span thousands of reads from the helper pipe.
  (when (eq process el-signal--process)
    (let ((pieces (process-get process 'partial)) (start 0))
      (while (string-match "\n" chunk start)
        (push (substring chunk start (match-beginning 0)) pieces)
        (setq start (match-end 0))
        (let ((line (apply #'concat (nreverse pieces))))
          (setq pieces nil)
          (condition-case err
              (el-signal--dispatch process
                                   (json-parse-string line :object-type 'alist :array-type 'list
                                                      :null-object nil :false-object nil))
            ;; Error data can include decrypted content. Report only the condition.
            (error (message "Signal: backend response error (%s)" (car err))))))
      (when (< start (length chunk)) (push (substring chunk start) pieces))
      (process-put process 'partial pieces))))

(provide 'el-signal-protocol)
;;; el-signal-protocol.el ends here
