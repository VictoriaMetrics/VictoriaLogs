import { FC, ReactNode } from "preact/compat";
import "./style.scss";

interface DetailsTableProps {
  title?: string;
  /** Rows with empty values are skipped */
  rows: [name: string, value: ReactNode][];
}

const DetailsTable: FC<DetailsTableProps> = ({ title, rows }) => {
  const visibleRows = rows.filter(([, value]) => Boolean(value));
  if (!visibleRows.length) return null;

  return (
    <div>
      {title && <h3 className="vm-alerts-table__title">{title}</h3>}
      <table className="vm-alerts-table vm-alerts-table_details">
        <tbody>
          {visibleRows.map(([name, value]) => (
            <tr key={name}>
              <th>{name}</th>
              <td>{value}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
};

export default DetailsTable;
