import { commands } from '../../../types/tauri-commands';
import type { DataMetadata, DataProvider } from './ParquetDataProvider';

const BASE64_CHUNK_SIZE = 8192;

function uint8ArrayToBase64(bytes: Uint8Array): string {
  const chunks: string[] = [];
  for (let i = 0; i < bytes.length; i += BASE64_CHUNK_SIZE) {
    const chunk = bytes.subarray(i, i + BASE64_CHUNK_SIZE);
    chunks.push(String.fromCharCode(...chunk));
  }
  return btoa(chunks.join(''));
}

/**
 * ORC文件数据提供者
 * 通过Rust后端流式或内存字节方式读取ORC文件
 */
export class OrcDataProvider implements DataProvider {
  private filePath: string;
  private previewContent?: Uint8Array;
  private cachedBase64: string | null = null;
  private metadata: DataMetadata | null = null;

  constructor(filePath: string, _fileSize: number, previewContent?: Uint8Array) {
    this.filePath = filePath;
    this.previewContent = previewContent;
  }

  private getFileName(): string {
    return this.filePath.split('?')[0].split(/[/\\]/).pop() || 'file.orc';
  }

  private getPreviewBase64(): string {
    if (!this.previewContent || this.previewContent.byteLength === 0) {
      throw new Error('ORC preview content is empty or unavailable');
    }
    if (this.cachedBase64 === null) {
      this.cachedBase64 = uint8ArrayToBase64(this.previewContent);
    }
    return this.cachedBase64;
  }

  async loadMetadata(): Promise<DataMetadata> {
    if (this.metadata) {
      return this.metadata;
    }

    try {
      const result = this.previewContent
        ? await commands.orcGetMetadataFromBytes(this.getPreviewBase64())
        : await commands.orcGetMetadata(this.filePath, this.getFileName());

      if (result.status === 'error') {
        throw new Error(`无法获取ORC文件元数据: ${result.error}`);
      }

      console.log('ORC元数据加载完成:', result.data);

      this.metadata = {
        numRows: Number(result.data.num_rows),
        numColumns: result.data.num_columns,
        columns: result.data.columns.map(col => ({
          name: col.name,
          type: col.type_name,
          logicalType: col.logical_type ?? undefined,
        })),
        fileSize: Number(result.data.file_size),
      };

      return this.metadata;
    } catch (error) {
      console.error('Error loading ORC metadata:', error);
      throw new Error(`Failed to load ORC metadata: ${error}`);
    }
  }

  async loadData(offset: number, limit: number): Promise<Record<string, unknown>[]> {
    if (!this.metadata) {
      await this.loadMetadata();
    }

    const totalRows = this.metadata?.numRows || 0;
    const validOffset = Math.max(0, Math.min(offset, totalRows));
    const validLimit = limit <= 0 ? 0 : Math.min(limit, totalRows - validOffset);

    if (validLimit <= 0) {
      return [];
    }

    try {
      const result = this.previewContent
        ? await commands.orcGetDataFromBytes(
            this.getPreviewBase64(),
            validOffset.toString(),
            validLimit.toString()
          )
        : await commands.orcGetData(
            this.filePath,
            this.getFileName(),
            validOffset.toString(),
            validLimit.toString()
          );

      if (result.status === 'error') {
        throw new Error(`无法获取ORC数据: ${result.error}`);
      }

      const rows = JSON.parse(result.data.rows_json) as Record<string, unknown>[];

      console.debug(
        `ORC数据加载完成: offset=${validOffset}, limit=${validLimit}, 实际返回=${rows.length}行`
      );

      return rows;
    } catch (error) {
      console.error('ORC数据加载失败:', error);
      throw new Error(`Failed to load ORC data: ${error}`);
    }
  }

  dispose(): void {
    this.metadata = null;
    this.previewContent = undefined;
    this.cachedBase64 = null;
  }
}
