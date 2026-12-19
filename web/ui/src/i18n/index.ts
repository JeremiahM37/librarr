import { useSyncExternalStore } from "react";
import { en, type Message, type TranslationKey } from "./en";
import { fr } from "./fr";
import { ru } from "./ru";
export type { TranslationKey };
export type Locale = "en" | "ru" | "fr";
const catalogs: Record<Locale, Partial<Record<TranslationKey, Message>>> = {
  en,
  fr,
  ru,
};
// Each language is named in itself (shown as the tooltip of its code in the
// header menu), so a reader who cannot read the current one finds their own.
export const locales: ReadonlyArray<{ code: Locale; label: string }> = [
  { code: "en", label: "English" },
  { code: "fr", label: "Français" },
  { code: "ru", label: "Русский" },
];
const event = "librarr:language";
const storageKey = "librarr_lang";
function isLocale(value: string | null | undefined): value is Locale {
  return locales.some((locale) => locale.code === value);
}
// A saved choice wins; otherwise the first browser language we have a
// catalog for, so a French or Russian browser starts in its own language.
const current = (): Locale => {
  const saved = localStorage.getItem(storageKey);
  if (isLocale(saved)) return saved;
  for (const tag of navigator.languages ?? [navigator.language]) {
    const base = tag?.toLowerCase().split("-")[0];
    if (isLocale(base)) return base;
  }
  return "en";
};
document.documentElement.lang = current();
function subscribe(listener: () => void) {
  window.addEventListener(event, listener);
  window.addEventListener("storage", listener);
  return () => {
    window.removeEventListener(event, listener);
    window.removeEventListener("storage", listener);
  };
}
export function setLanguage(locale: Locale) {
  localStorage.setItem(storageKey, locale);
  document.documentElement.lang = locale;
  window.dispatchEvent(new Event(event));
}
export function translate(
  locale: Locale,
  key: TranslationKey,
  values: Record<string, string | number> = {},
) {
  const own = catalogs[locale][key];
  const message: Message = own || en[key];
  let result =
    typeof message === "string"
      ? message
      : (message[
          new Intl.PluralRules(own ? locale : "en").select(Number(values.n))
        ] ?? message.other);
  for (const [name, value] of Object.entries(values))
    result = result.replaceAll(`{${name}}`, String(value));
  return result;
}
// Month names rather than numbers: 03/04 reads differently across countries,
// and the chosen language does not say which one the reader is in.
export function formatDate(
  locale: Locale,
  date: Date | string | number,
  timeStyle?: "short",
): string {
  return new Date(date).toLocaleString(locale, {
    dateStyle: "medium",
    timeStyle,
  });
}
const sizeUnits = ["byte", "kilobyte", "megabyte", "gigabyte", "terabyte"];
// Sizes some sources already send as text are shown as they are.
export function formatSize(locale: Locale, value?: number | string): string {
  if (typeof value === "string") return value;
  if (!value) return "";
  let unit = 0;
  while (value >= 1024 && unit < sizeUnits.length - 1) {
    value /= 1024;
    unit++;
  }
  const digits = unit ? 1 : 0;
  return new Intl.NumberFormat(locale, {
    style: "unit",
    unit: sizeUnits[unit],
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  }).format(value);
}
// One decimal and a short unit: "12.5h", "42.3%".
export function formatUnit(
  locale: Locale,
  value: number,
  unit: "hour" | "percent",
): string {
  return new Intl.NumberFormat(locale, {
    style: "unit",
    unit,
    unitDisplay: "narrow",
    minimumFractionDigits: 1,
    maximumFractionDigits: 1,
  }).format(value);
}
export function useTranslation() {
  const locale = useSyncExternalStore(subscribe, current);
  return {
    locale,
    t: (key: TranslationKey, values?: Record<string, string | number>) =>
      translate(locale, key, values),
    setLanguage,
  };
}
