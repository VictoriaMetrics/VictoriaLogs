import { processNavigationItems } from "./utils";
import { getLogsNavigation } from "./navigation";
import { useAppState } from "../state/common/StateContext";

const useNavigationMenu = () => {
  const { appConfig } = useAppState();
  const menu = getLogsNavigation(!!appConfig.vmalert?.enabled);
  return processNavigationItems(menu);
};

export default useNavigationMenu;


