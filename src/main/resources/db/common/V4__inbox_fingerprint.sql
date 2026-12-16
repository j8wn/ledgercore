-- NULL denotes a handled pre-upgrade event with no retained input bytes.
ALTER TABLE inbox ADD COLUMN fingerprint text CHECK (fingerprint ~ '^[a-f0-9]{64}$');
