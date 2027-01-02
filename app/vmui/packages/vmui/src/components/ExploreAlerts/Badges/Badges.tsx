import { FC } from "preact/compat";
import classNames from "classnames";
import "./style.scss";

interface BadgesProps {
  items: string[];
}

export const Badges: FC<BadgesProps> = ({ items }) => {
  if (!items.length) return null;

  return (
    <div className="vm-alerts-badges">
      {items.map(item => (
        <span
          className="vm-alerts-badge"
          key={item}
          title={item}
        >
          {item}
        </span>
      ))}
    </div>
  );
};

export const LabelBadges: FC<{ labels: Record<string, string> }> = ({ labels }) => (
  <Badges items={Object.entries(labels).map(([name, value]) => `${name}: ${value}`)}/>
);

export const StateBadges: FC<{ states: Record<string, number> }> = ({ states }) => (
  <div className="vm-alerts-badges">
    {Object.entries(states).map(([state, count]) => (
      <span
        className={classNames("vm-alerts-badge", `vm-alerts-badge_${state}`)}
        key={state}
      >
        {count > 1 ? `${state}: ${count}` : state}
      </span>
    ))}
  </div>
);
