"""Explicit component contract for standalone database snapshots."""
from typing import Literal

BackupScope = Literal['postgresql', 'combined']


def components(scope: BackupScope) -> list[str]:
    if scope == 'postgresql':
        return ['postgresql']
    if scope == 'combined':
        return ['postgresql', 'neo4j']
    raise ValueError('Backup scope must be postgresql or combined')


def manifest_components(manifest: dict) -> list[str]:
    version = int(manifest.get('backup_format_version') or 0)
    if version >= 5:
        if version != 5:
            raise RuntimeError('Unsupported standalone backup format')
        try:
            included = components(manifest.get('backup_scope'))
        except ValueError as error:
            raise RuntimeError('Missing or invalid backup scope') from error
        if manifest.get('databases') != included or (manifest.get('neo4j') and 'neo4j' not in included):
            raise RuntimeError('Backup component manifest is inconsistent')
        return included
    # Existing recovery points retain their original contract.
    return ['postgresql', 'neo4j'] if version == 4 or manifest.get('neo4j') else ['postgresql']
