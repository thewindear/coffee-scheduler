import {
  type ColumnDef,
  type OnChangeFn,
  type RowSelectionState,
  flexRender,
  getCoreRowModel,
  useReactTable,
} from '@tanstack/react-table'
import { useTranslation } from 'react-i18next'
import { Skeleton } from '@/components/ui/skeleton'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { cn } from '@/lib/utils'

export interface DataTableColumnMeta {
  headClassName?: string
  cellClassName?: string
  skeletonClassName?: string
}

interface DataTableProps<TData, TValue> {
  columns: ColumnDef<TData, TValue>[]
  data: TData[]
  isLoading?: boolean
  emptyText?: string
  rowSelection?: RowSelectionState
  onRowSelectionChange?: OnChangeFn<RowSelectionState>
  getRowId?: (row: TData, index: number) => string
  onRowClick?: (row: TData) => void
  skeletonRows?: number
  stickyActions?: boolean
}

const STICKY_ACTION_HEAD_CLASS =
  'sticky right-0 z-10 bg-card shadow-[-1px_0_0_0_var(--border),-6px_0_12px_-6px_rgb(0_0_0/0.08)]'
const STICKY_ACTION_CELL_CLASS =
  'sticky right-0 z-10 bg-card shadow-[-1px_0_0_0_var(--border),-6px_0_12px_-6px_rgb(0_0_0/0.08)] group-hover:bg-muted group-data-[state=selected]:bg-muted'
const STICKY_ACTION_SKELETON_CLASS =
  'sticky right-0 z-10 bg-card shadow-[-1px_0_0_0_var(--border)]'

export function DataTable<TData, TValue>({
  columns,
  data,
  isLoading = false,
  emptyText,
  rowSelection,
  onRowSelectionChange,
  getRowId,
  onRowClick,
  skeletonRows = 5,
  stickyActions = true,
}: DataTableProps<TData, TValue>) {
  const { t } = useTranslation()

  const table = useReactTable({
    data,
    columns,
    getRowId,
    state: rowSelection ? { rowSelection } : undefined,
    enableRowSelection: Boolean(onRowSelectionChange),
    onRowSelectionChange,
    getCoreRowModel: getCoreRowModel(),
  })

  return (
    <div className="overflow-hidden rounded-md border bg-card">
      <Table>
        <TableHeader>
          {table.getHeaderGroups().map((headerGroup) => (
            <TableRow key={headerGroup.id}>
              {headerGroup.headers.map((header) => {
                const meta = header.column.columnDef.meta as DataTableColumnMeta | undefined
                return (
                  <TableHead
                    key={header.id}
                    className={cn(
                      stickyActions && header.column.id === 'actions' && STICKY_ACTION_HEAD_CLASS,
                      meta?.headClassName,
                    )}
                  >
                    {header.isPlaceholder
                      ? null
                      : flexRender(header.column.columnDef.header, header.getContext())}
                  </TableHead>
                )
              })}
            </TableRow>
          ))}
        </TableHeader>
        <TableBody>
          {isLoading ? (
            Array.from({ length: skeletonRows }).map((_, idx) => (
              <TableRow key={`skeleton-${idx}`}>
                {columns.map((col, colIdx) => {
                  const meta = col.meta as DataTableColumnMeta | undefined
                  return (
                    <TableCell
                      key={`skeleton-cell-${idx}-${colIdx}`}
                      className={cn(
                        stickyActions && col.id === 'actions' && STICKY_ACTION_SKELETON_CLASS,
                        meta?.skeletonClassName ?? meta?.cellClassName,
                      )}
                    >
                      <Skeleton className="h-4 w-full" />
                    </TableCell>
                  )
                })}
              </TableRow>
            ))
          ) : table.getRowModel().rows.length === 0 ? (
            <TableRow>
              <TableCell colSpan={columns.length} className="h-24 text-center text-muted-foreground">
                {emptyText ?? t('common.empty')}
              </TableCell>
            </TableRow>
          ) : (
            table.getRowModel().rows.map((row) => (
              <TableRow
                key={row.id}
                data-state={row.getIsSelected() && 'selected'}
                className={cn(onRowClick && 'cursor-pointer')}
                onClick={() => onRowClick?.(row.original)}
              >
                {row.getVisibleCells().map((cell) => {
                  const meta = cell.column.columnDef.meta as DataTableColumnMeta | undefined
                  return (
                    <TableCell
                      key={cell.id}
                      className={cn(
                        stickyActions && cell.column.id === 'actions' && STICKY_ACTION_CELL_CLASS,
                        meta?.cellClassName,
                      )}
                    >
                      {flexRender(cell.column.columnDef.cell, cell.getContext())}
                    </TableCell>
                  )
                })}
              </TableRow>
            ))
          )}
        </TableBody>
      </Table>
    </div>
  )
}
