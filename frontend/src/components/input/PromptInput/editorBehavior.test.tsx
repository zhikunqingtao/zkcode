import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import PromptInput from './index';
import { useEditorPreferencesStore } from '@/store/editorPreferencesStore';
import { useDialogStore } from '@/store/dialogStore';
import { usePermissionStore } from '@/store/permissionStore';
import { usePromptDraftStore } from '@/store/promptDraftStore';
import { useSessionStore } from '@/store/sessionStore';
import { useAppUiStore } from '@/store/appUiStore';
import { useCommandStore } from '@/store/commandStore';

function composer(runActive = false) {
    const submit = vi.fn().mockResolvedValue(true); const interrupt = vi.fn();
    const slash = vi.fn().mockResolvedValue(true);
    render(<PromptInput sessionId="editor-test" onSubmit={submit} onSlashCommand={slash} onInterrupt={interrupt} onImmediateInterrupt={interrupt} disabled={false} runActive={runActive} compacting={false} permissionMode="dont_ask" messages={[]} commands={[]} />);
    return { input: screen.getByRole('textbox', { name: '输入消息' }) as HTMLTextAreaElement, submit, interrupt, slash };
}
const previousScroll = HTMLElement.prototype.scrollIntoView;
beforeEach(() => {
    HTMLElement.prototype.scrollIntoView = vi.fn();
    useEditorPreferencesStore.setState({ preferences: { vimEnabled: false, keybindings: {} }, loading: false, saving: false });
    useDialogStore.setState({ activeDialog: null });
    usePermissionStore.setState({ pendingPermissions: [] });
    useAppUiStore.setState({ elicitationDialog: null });
    useSessionStore.setState({ sessionId: 'editor-test' });
    usePromptDraftStore.setState({ drafts: {} });
    useCommandStore.setState({ commands: [
        { name: 'undo', description: 'Undo', category: 'builtin', commandType: 'LOCAL' },
        { name: 'rewind', description: 'Rewind', category: 'builtin', commandType: 'LOCAL_JSX', aliases: ['restore'] },
        { name: 'review', description: 'Review', category: 'builtin', commandType: 'PROMPT' },
    ] });
});
afterEach(() => {
    cleanup();
    HTMLElement.prototype.scrollIntoView = previousScroll;
});
it('submits an exact /undo once from the textarea without accepting partial commands or IME Enter', async () => {
    const { input, submit, slash } = composer();
    for (const value of ['/und', '/review']) {
        fireEvent.change(input, { target: { value } });
        fireEvent.keyDown(input, { key: 'Enter' });
    }
    fireEvent.change(input, { target: { value: '/undo' } });
    fireEvent.keyDown(input, { key: 'Enter', isComposing: true });
    fireEvent.keyDown(input, { key: 'Enter', repeat: true });
    expect(slash).not.toHaveBeenCalled();
    expect(fireEvent.keyDown(input, { key: 'Enter' })).toBe(false);
    fireEvent.keyDown(input, { key: 'Enter' });
    await waitFor(() => expect(input).toHaveValue(''));
    expect(slash).toHaveBeenCalledExactlyOnceWith('/undo');
    expect(submit).not.toHaveBeenCalled();
});
it('uses the configured submit key for /rewind and exact local aliases', async () => {
    useEditorPreferencesStore.setState({ preferences: { vimEnabled: false, keybindings: { 'chat:submit': 'ctrl+enter' } } });
    const { input, submit, slash } = composer();
    for (const value of ['/rewind', '/restore']) {
        fireEvent.change(input, { target: { value } });
        expect(fireEvent.keyDown(input, { key: 'Enter' })).toBe(true);
        expect(fireEvent.keyDown(input, { key: 'Enter', ctrlKey: true })).toBe(false);
        await waitFor(() => expect(input).toHaveValue(''));
    }
    expect(slash.mock.calls).toEqual([['/rewind'], ['/restore']]);
    expect(submit).not.toHaveBeenCalled();
});
it('dispatches the configured submit key and leaves an unmapped Enter to native editing', async () => {
    useEditorPreferencesStore.setState({ preferences: { vimEnabled: false, keybindings: { 'chat:submit': 'ctrl+enter' } } });
    const { input, submit } = composer();
    fireEvent.change(input, { target: { value: 'configured submit' } });
    fireEvent.keyDown(input, { key: 'Enter' }); expect(submit).not.toHaveBeenCalled();
    fireEvent.keyDown(input, { key: 'Enter', ctrlKey: true });
    await waitFor(() => expect(submit).toHaveBeenCalledTimes(1));
    expect(submit.mock.calls[0][0].text).toBe('configured submit');
});
it('does not open global actions over an active modal', () => {
    composer(); act(() => useDialogStore.setState({ activeDialog: 'settings' }));
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true });
    expect(screen.queryByPlaceholderText('Type a command...')).toBeNull();
});
it('keeps textarea selection copy available while Ctrl+C at a caret interrupts immediately', () => {
    const { input, interrupt } = composer(true);
    fireEvent.change(input, { target: { value: 'copy this text' } });
    input.setSelectionRange(0, 4);
    fireEvent.keyDown(input, { key: 'c', ctrlKey: true }); expect(interrupt).not.toHaveBeenCalled();
    input.setSelectionRange(4, 4);
    fireEvent.keyDown(input, { key: 'c', ctrlKey: true }); expect(interrupt).toHaveBeenCalledTimes(1);
});
