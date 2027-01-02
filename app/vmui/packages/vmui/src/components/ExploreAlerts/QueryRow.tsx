import { FC } from "preact/compat";
import { Link, useSearchParams } from "react-router-dom";
import { AlertsGroup } from "../../types/alerts";
import Button from "../Main/Button/Button";
import CodeExample from "../Main/CodeExample/CodeExample";
import { SearchIcon } from "../Main/Icons";
import { getQueryLink } from "./helpers";

interface QueryRowProps {
  query: string;
  /** The evaluation time of the query */
  time: string;
  group: AlertsGroup;
}

const QueryRow: FC<QueryRowProps> = ({ query, time, group }) => {
  const [searchParams] = useSearchParams();

  return (
    <div className="vm-alerts-query">
      <CodeExample code={query}/>
      <Button
        as={Link}
        to={getQueryLink(query, time, group, searchParams)}
        target="_blank"
        rel="noreferrer"
        variant="outlined"
        size="small"
        startIcon={<SearchIcon/>}
      >
        Run query
      </Button>
    </div>
  );
};

export default QueryRow;
