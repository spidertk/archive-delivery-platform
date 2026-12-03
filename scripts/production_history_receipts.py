"""Keep historical SFTP proofs and new local directory proofs distinct across recovery and reclamation."""

import re


SFTP_RECEIPT = ('business-sftp.json', 'businessSftpReceiptSha256', 'businessSftp')
DIRECTORY_RECEIPT = ('ftp-directory.json', 'ftpDirectoryReceiptSha256', 'ftpDirectory')


def supplemental_receipt(verified):
    """Select the immutable evidence type bound to the accepted wave, including existing readback receipts."""
    matches = [spec for spec in (SFTP_RECEIPT, DIRECTORY_RECEIPT) if spec[1] in verified]
    if len(matches) != 1:
        raise ValueError('Expected exactly one delivery evidence digest')
    filename, key, request_field = matches[0]
    digest = verified[key]
    if not isinstance(digest, str) or re.fullmatch(r'[a-f0-9]{64}', digest) is None:
        raise ValueError('Invalid delivery evidence digest')
    return filename, digest, request_field


def directory_receipt(delivery_id, entity, day, files):
    """Bind the verified file set to one physical entity, business date and PostgreSQL submit."""
    return {'schemaVersion': 1, 'kind': 'FTP_LOCAL_DIRECTORY', 'deliveryId': delivery_id,
            'targetHost': entity, 'deliveryDate': day, 'files': sorted(files, key=lambda file: file['filename'])}
