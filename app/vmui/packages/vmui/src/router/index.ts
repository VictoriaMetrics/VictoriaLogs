const router = {
  home: "/",
  overview: "/overview",
  icons: "/icons",
  rules: "/rules",
  notifiers: "/notifiers",
};

export interface RouterOptionsHeader {
  tenant?: boolean,
  timeSelector?: boolean,
}

export interface RouterOptions {
  title?: string,
  header: RouterOptionsHeader
}

export const routerOptions: { [key: string]: RouterOptions } = {
  [router.home]: {
    title: "Query",
    header: {
      tenant: true,
      timeSelector: true,
    }
  },
  [router.overview]: {
    title: "Overview",
    header: {
      tenant: true,
      timeSelector: true,
    }
  },
  [router.icons]: {
    title: "Icons",
    header: {}
  },
  [router.rules]: {
    title: "Rules",
    header: {}
  },
  [router.notifiers]: {
    title: "Notifiers",
    header: {}
  },
};

export default router;
