import { beforeEach, describe, expect, it, vi } from 'vitest';
import { applyTheme, loadInitialTheme, THEME_STORAGE_KEY } from '../lib/theme';

describe('theme', () => {
  beforeEach(() => {
    window.localStorage.clear();
    document.documentElement.classList.remove('dark');
  });

  it('detects system preference when localStorage is empty', () => {
    vi.stubGlobal(
      'matchMedia',
      vi.fn().mockReturnValue({ matches: true }),
    );
    expect(loadInitialTheme()).toBe('dark');

    vi.stubGlobal(
      'matchMedia',
      vi.fn().mockReturnValue({ matches: false }),
    );
    expect(loadInitialTheme()).toBe('light');
  });

  it('persists manual theme selection in localStorage and syncs html.dark', () => {
    applyTheme('dark', true);
    expect(window.localStorage.getItem(THEME_STORAGE_KEY)).toBe('dark');
    expect(document.documentElement.classList.contains('dark')).toBe(true);

    applyTheme('light', true);
    expect(window.localStorage.getItem(THEME_STORAGE_KEY)).toBe('light');
    expect(document.documentElement.classList.contains('dark')).toBe(false);
    expect(loadInitialTheme()).toBe('light');
  });
});
