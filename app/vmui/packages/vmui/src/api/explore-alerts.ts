const getVmalertUrl = (server: string) => `${server}/select/vmalert/api/v1`;

export const getGroupsUrl = (server: string) => `${getVmalertUrl(server)}/rules?datasource_type=vlogs`;

export const getRuleUrl = (server: string, groupId: string, ruleId: string) => {
  const params = new URLSearchParams({ group_id: groupId, rule_id: ruleId });
  return `${getVmalertUrl(server)}/rule?${params}`;
};

export const getNotifiersUrl = (server: string) => `${getVmalertUrl(server)}/notifiers`;
