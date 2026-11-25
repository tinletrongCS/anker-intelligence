import { createContext, useContext, useMemo, type ReactNode } from 'react';

import type { Taxonomy } from '../api/types';
import { useApi } from '../api/useApi';

// Nhãn ngành của taxonomy v2 trong lúc tải API.
const FALLBACK_CATEGORIES: Taxonomy['categories'] = [
  { category_id: 'wired_charger', display_name: 'Sạc có dây' },
  { category_id: 'cable', display_name: 'Cáp sạc' },
  { category_id: 'power_bank', display_name: 'Pin dự phòng' },
  { category_id: 'wireless_charger', display_name: 'Sạc không dây' },
  { category_id: 'phone_case', display_name: 'Ốp điện thoại' },
];

const TaxonomyContext = createContext<Taxonomy | null>(null);

export function TaxonomyProvider({ children }: { children: ReactNode }) {
  const taxonomy = useApi<Taxonomy>('/taxonomy');
  return <TaxonomyContext.Provider value={taxonomy.data}>{children}</TaxonomyContext.Provider>;
}

const humanize = (id: string) => {
  const text = id.replaceAll('_', ' ');
  return text.charAt(0).toUpperCase() + text.slice(1);
};

export function useLabels() {
  const taxonomy = useContext(TaxonomyContext);
  return useMemo(() => {
    const categories = taxonomy?.categories.length ? taxonomy.categories : FALLBACK_CATEGORIES;
    const categoryNames = new Map(categories.map((c) => [c.category_id, c.display_name]));
    const aspectNames = new Map((taxonomy?.aspects ?? []).map((a) => [a.aspect_id, a.display_name]));
    const applicability = new Map((taxonomy?.applicability ?? []).map((a) => [a.category_id, a.aspect_ids]));
    const aspects = taxonomy?.aspects ?? [];
    return {
      categories,
      aspects,
      category: (id: string | null | undefined) => (id ? (categoryNames.get(id) ?? humanize(id)) : 'Tất cả'),
      aspect: (id: string) => aspectNames.get(id) ?? humanize(id),
      /** Khía cạnh áp dụng cho một ngành; không có ngành thì trả mọi khía cạnh. */
      aspectsFor: (categoryId: string | null | undefined) =>
        categoryId && applicability.has(categoryId)
          ? aspects.filter((a) => applicability.get(categoryId)!.includes(a.aspect_id))
          : aspects,
    };
  }, [taxonomy]);
}
